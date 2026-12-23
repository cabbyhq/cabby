import assert from 'node:assert/strict';
import { test } from 'node:test';
import nacl from 'tweetnacl';
import { setTimeout as sleep } from 'node:timers/promises';
import { MISSIGNED_CACHE_CHANNEL, member, trigger } from './support/app.js';
import { APP_KEY } from './support/cabby.js';
import { connect, eventually, nextEvent, record, subscribe, useServer } from './support/clients.js';
import { startApp, startWebhookApp } from './support/sdk.js';

const server = useServer();

// Without `--pusher_cache_channels` Cabby refuses subscriptions to Pusher cache
// channels, signed or not, with `pusher:subscription_error` on the
// channel, and the channel receives nothing.

// A `private-encrypted-` channel needs a client with tweetnacl and a shared
// secret in its authorization: a local handler gives one, with a signature
// Cabby does not check for a cache channel.
const encrypted = {
  nacl,
  channelAuthorization: {
    customHandler: (_params, callback) =>
      callback(null, {
        auth: `${APP_KEY}:unchecked`,
        shared_secret: Buffer.alloc(nacl.secretbox.keyLength).toString('base64'),
      }),
  },
};

for (const [name, options] of [
  ['cache-orders'],
  ['cache-private-orders'],
  ['cache-presence-room'],
  ['private-cache-orders'],
  ['presence-cache-room'],
  ['private-encrypted-cache-orders', encrypted],
]) {
  test(`a subscription to the cache channel ${name} gets pusher:subscription_error`, async (t) => {
    const a = await connect(t, server, '1', options);
    const channel = a.subscribe(name);
    const delivered = record(channel, 'x');

    const error = await nextEvent(channel, 'pusher:subscription_error');
    assert.deepEqual(error, { type: 'UnsupportedChannel', error: 'cache channels are not supported', status: 400 });
    assert.equal(channel.subscribed, false);

    // The marker, triggered after `x`, bounds the wait for it.
    const after = await subscribe(a, 'after-refusal');
    const marker = nextEvent(after, 'marker');
    await trigger(server.cabby, name, 'x');
    await trigger(server.cabby, 'after-refusal', 'marker');
    await marker;
    assert.deepEqual(delivered, []);
  });
}

// With `--pusher_cache_channels`, a new subscriber gets the channel's last
// event, or `pusher:cache_miss`, right after `pusher:subscription_succeeded`.

const ENABLED = '--pusher_cache_channels';

/**
 * Subscribes `pusher` to `name`; resolves with the channel and the first two
 * events it emits, as `[name, data]`. `log` goes on collecting them.
 */
async function firstEvents(pusher, name) {
  const channel = pusher.subscribe(name);
  const log = [];
  await eventually(
    (resolve) =>
      channel.bind_global((event, data) => {
        log.push([event, data]);
        if (log.length === 2) resolve();
      }),
    `answer on ${name}`,
  );
  return { channel, log };
}

/**
 * Checks a miss, a live event and the replay of the last of two events on
 * `name`, published with the server SDK. Returns the second subscription.
 */
async function missThenReplay(t, name, options) {
  const app = await startApp(t, ENABLED);
  const a = await connect(t, app, '1', options);
  const first = await firstEvents(a, name);
  assert.equal(first.log[0][0], 'pusher:subscription_succeeded');
  assert.deepEqual(first.log[1], ['pusher:cache_miss', undefined]);

  for (const total of [1, 2]) {
    const live = nextEvent(first.channel, 'updated');
    await app.pusher.trigger(name, 'updated', { total });
    assert.deepEqual(await live, { total });
  }

  const b = await connect(t, app, '2', options);
  const second = await firstEvents(b, name);
  assert.equal(second.log[0][0], 'pusher:subscription_succeeded');
  assert.deepEqual(second.log[1], ['updated', { total: 2 }]);

  // The next event is the live one: the replay was sent once.
  const live = nextEvent(second.channel, 'updated');
  await app.pusher.trigger(name, 'updated', { total: 3 });
  assert.deepEqual(await live, { total: 3 });
  assert.deepEqual(second.log.slice(2), [['updated', { total: 3 }]]);
  return { ...second, app };
}

test('cache-orders: a miss, then the last event for a new subscriber', async (t) => {
  await missThenReplay(t, 'cache-orders');
});

test('private-cache-orders: the last event for a signed subscriber', async (t) => {
  await missThenReplay(t, 'private-cache-orders');
});

test('private-encrypted-cache-orders: the last event is replayed and decrypted', async (t) => {
  await missThenReplay(t, 'private-encrypted-cache-orders', { nacl });
});

test('presence-cache-room: the members, then the last event', async (t) => {
  const { channel, log } = await missThenReplay(t, 'presence-cache-room');
  assert.equal(channel.members.count, 2);
  assert.deepEqual(channel.members.me, { id: '2', info: member('2').user_info });
  assert.equal(log[0][1].count, 2);
});

test('private-cache-missigned: a bad signature gets no cached event', async (t) => {
  // The endpoint of `useServer`, which signs this channel with another secret.
  const app = await startApp(t, ENABLED);
  await app.pusher.trigger(MISSIGNED_CACHE_CHANNEL, 'updated', { total: 1 });
  const a = await connect(t, { ...app, endpoint: server.endpoint }, '1');
  const channel = a.subscribe(MISSIGNED_CACHE_CHANNEL);
  const log = [];
  channel.bind_global((...event) => log.push(event));
  const error = await nextEvent(a.connection, 'error');
  assert.equal(error.data.code, 4009);

  // Commands run in order: this confirmation follows all the refused one sent.
  await subscribe(a, 'after-refusal');
  assert.equal(channel.subscribed, false);
  assert.deepEqual(log, []);
});

test('an event older than --history_ttl is a miss', async (t) => {
  const app = await startApp(t, ENABLED, '--history_ttl=1');
  await app.pusher.trigger('cache-orders', 'updated', { total: 1 });
  await sleep(2_500);
  const { log } = await firstEvents(await connect(t, app, '1'), 'cache-orders');
  assert.deepEqual(log[1], ['pusher:cache_miss', undefined]);
});

test('a cache_miss webhook is sent when it is selected, and only for a miss', async (t) => {
  const app = await startWebhookApp(t, { args: [ENABLED, '--pusher_webhook_events=cache_miss'] });
  await app.pusher.trigger('cache-hit', 'updated', { total: 1 });
  const a = await connect(t, app, '1');
  assert.deepEqual((await firstEvents(a, 'cache-hit')).log[1], ['updated', { total: 1 }]);
  for (const name of ['cache-orders', 'presence-cache-room']) {
    assert.deepEqual((await firstEvents(a, name)).log[1], ['pusher:cache_miss', undefined]);
  }
  // Stopping the server flushes its webhooks.
  await app.cabby.stop();
  assert.deepEqual(app.events(), [
    { name: 'cache_miss', channel: 'cache-orders' },
    { name: 'cache_miss', channel: 'presence-cache-room' },
  ]);
});

test('no cache_miss webhook is sent by default', async (t) => {
  const app = await startWebhookApp(t, { args: [ENABLED] });
  const a = await connect(t, app, '1');
  assert.deepEqual((await firstEvents(a, 'cache-orders')).log[1], ['pusher:cache_miss', undefined]);
  await app.cabby.stop();
  assert.deepEqual(app.events().map(({ name }) => name), ['channel_occupied', 'channel_vacated']);
});
