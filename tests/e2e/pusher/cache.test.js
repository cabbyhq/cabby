import assert from 'node:assert/strict';
import { test } from 'node:test';
import nacl from 'tweetnacl';
import { trigger } from './support/app.js';
import { APP_KEY } from './support/cabby.js';
import { connect, nextEvent, record, subscribe, useServer } from './support/clients.js';

const server = useServer();

// Cabby keeps no last event for Pusher cache channels: it refuses their
// subscriptions, signed or not, with `pusher:subscription_error` on the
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
