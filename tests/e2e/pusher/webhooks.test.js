import assert from 'node:assert/strict';
import { test } from 'node:test';
import { connect, connectEcho, EVENT_TIMEOUT_MS, eventually, nextEvent, subscribe } from './support/clients.js';
import { startWebhookApp } from './support/sdk.js';

const wait = (t, check) => t.waitFor(check, { timeout: EVENT_TIMEOUT_MS });
const occupied = (channel) => ({ name: 'channel_occupied', channel });
const vacated = (channel) => ({ name: 'channel_vacated', channel });

// A terminal counter tells us when Cabby has finished trying this batch.
function waitForCounter(t, app, outcome) {
  return wait(t, async () => {
    const response = await fetch(`${app.cabby.url}/metrics`);
    assert.equal(response.status, 200);
    assert.match(await response.text(), new RegExp(`^anycable_go_pusher_webhook_${outcome}_total 1$`, 'm'));
  });
}

test('webhooks batch occupancy changes on subscribe, unsubscribe and disconnect', async (t) => {
  const app = await startWebhookApp(t, { args: ['--pusher_webhook_batch_window=200'] });
  const client = await connect(t, app, '1');
  await Promise.all([subscribe(client, 'orders'), subscribe(client, 'news')]);
  await wait(t, () => assert.equal(app.requests.length, 1));
  assert.deepEqual(app.requests[0].events, [occupied('orders'), occupied('news')]);
  client.unsubscribe('orders');
  await wait(t, () => assert.deepEqual(app.events().at(-1), vacated('orders')));
  client.disconnect();
  await wait(t, () => assert.deepEqual(app.events(), [
    occupied('orders'), occupied('news'), vacated('orders'), vacated('news'),
  ]));
});

test('presence webhooks count a user once until their last socket leaves or expires', async (t) => {
  const app = await startWebhookApp(t, { args: ['--presence_ttl=1'] });
  const client = await connect(t, app, '1');
  const echo = await connectEcho(t, app, '1');
  const channel = 'presence-room';
  const members = () => app.events().filter(({ name }) => name.startsWith('member_'));
  const added = { name: 'member_added', channel, user_id: '1' };
  const removed = { name: 'member_removed', channel, user_id: '1' };
  await eventually((resolve) => echo.join('room').here(resolve), 'Echo presence subscription');
  await subscribe(client, channel);
  client.unsubscribe(channel);
  // Wait for a later event on this socket before checking for an early removal.
  await subscribe(client, 'marker');
  await wait(t, () => assert.deepEqual(app.events().at(-1), occupied('marker')));
  assert.deepEqual(members(), [added]);
  echo.leave('room');
  await wait(t, () => assert.deepEqual(members(), [added, removed]));

  await subscribe(client, channel);
  await wait(t, () => assert.deepEqual(members(), [added, removed, added]));
  const disconnected = Date.now();
  client.disconnect();
  await wait(t, () => assert.deepEqual(members(), [added, removed, added, removed]));
  assert.ok(Date.now() - disconnected >= 1000, 'presence lasts for the configured TTL');
});

test('default webhooks omit client events delivered to peers', async (t) => {
  const app = await startWebhookApp(t);
  const sender = await connect(t, app, '1');
  const peer = await connect(t, app, '2');
  const channel = await subscribe(sender, 'private-chat');
  const received = nextEvent(await subscribe(peer, 'private-chat'), 'client-wave');
  channel.trigger('client-wave', { hi: true });
  assert.deepEqual(await received, { hi: true });
  await subscribe(sender, 'marker');
  await wait(t, () => assert.deepEqual(app.events(), [occupied('private-chat'), occupied('marker')]));
});

test('opt-in client_event includes the sender, omits private user_id and skips oversized data', async (t) => {
  const app = await startWebhookApp(t, {
    args: [
      '--pusher_webhook_events=channel_occupied,channel_vacated,member_added,member_removed,client_event',
      '--pusher_webhook_max_client_event_size=64',
    ],
  });
  const client = await connect(t, app, '1');
  const echo = await connectEcho(t, app, '2');
  const chat = await subscribe(client, 'private-chat');
  const room = await subscribe(client, 'presence-room');
  const privateChat = echo.private('chat');
  await eventually((resolve) => privateChat.subscribed(resolve), 'Echo private subscription');
  const presence = echo.join('room');
  await eventually((resolve) => presence.here(resolve), 'Echo presence subscription');

  const typing = eventually((resolve) => privateChat.listenForWhisper('typing', resolve), 'typing whisper');
  chat.trigger('client-typing', { active: true });
  assert.deepEqual(await typing, { active: true });
  const large = { text: 'x'.repeat(65) };
  const message = nextEvent(room, 'client-message');
  presence.whisper('message', large);
  assert.deepEqual(await message, large);
  const wave = nextEvent(room, 'client-wave');
  presence.whisper('wave', { hi: true });
  assert.deepEqual(await wave, { hi: true });

  const whispers = () => app.events().filter(({ name }) => name === 'client_event');
  await wait(t, () => assert.deepEqual(whispers(), [
    {
      name: 'client_event', channel: 'private-chat', event: 'client-typing',
      data: '{"active":true}', socket_id: client.connection.socket_id,
    },
    {
      name: 'client_event', channel: 'presence-room', event: 'client-wave',
      data: '{"hi":true}', socket_id: echo.socketId(), user_id: '2',
    },
  ]));
  await waitForCounter(t, app, 'dropped');
});

test('a 503 retries the same signed batch until a 200 acknowledges it', async (t) => {
  const app = await startWebhookApp(t, { replies: [503, 200] });
  await subscribe(await connect(t, app, '1'), 'orders');
  await waitForCounter(t, app, 'sent');
  assert.equal(app.requests.length, 2);
  assert.deepEqual(app.requests[0].events, [occupied('orders')]);
  assert.deepEqual(app.requests[1], app.requests[0]);
});

for (const status of [400, 302]) {
  test(`a ${status} ends webhook delivery without retry or redirect`, async (t) => {
    const reply = status === 302 ? (req, res) => res.writeHead(302, { Location: '/other' }).end() : status;
    const app = await startWebhookApp(t, { replies: [reply] });
    await subscribe(await connect(t, app, '1'), 'orders');
    await waitForCounter(t, app, 'failed');
    assert.equal(app.requests.length, 1);
    assert.deepEqual(app.events(), [occupied('orders')]);
  });
}

test('a loopback webhook destination requires explicit opt-in', async (t) => {
  const app = await startWebhookApp(t, { allowLocal: false });
  await subscribe(await connect(t, app, '1'), 'orders');
  await waitForCounter(t, app, 'failed');
  assert.deepEqual(app.requests, []);
});
