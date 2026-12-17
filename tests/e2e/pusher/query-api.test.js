import assert from 'node:assert/strict';
import { test } from 'node:test';
import { connect, connectEcho, eventually, flushed, nextEvent, subscribe } from './support/clients.js';
import { startApp } from './support/sdk.js';

const info = 'user_count,subscription_count';
const get = async (pusher, path, params) => (await pusher.get({ path, params })).json();

test('channels lists occupied channels and filters by prefix with optional counts', async (t) => {
  const app = await startApp(t);
  const { pusher } = app;
  const client = await connect(t, app, '1');
  assert.deepEqual(await get(pusher, '/channels'), { channels: {} });
  await subscribe(client, 'orders');
  await subscribe(client, 'private-orders');
  await subscribe(client, 'presence-room');
  assert.deepEqual(await get(pusher, '/channels'), {
    channels: { orders: {}, 'private-orders': {}, 'presence-room': {} },
  });
  assert.deepEqual(await get(pusher, '/channels', { filter_by_prefix: 'ord' }), { channels: { orders: {} } });
  assert.deepEqual(await get(pusher, '/channels', { filter_by_prefix: 'presence-', info }), {
    channels: { 'presence-room': { user_count: 1, subscription_count: 1 } },
  });
});

test('channel info and users distinguish sockets from members authorized through Echo and pusher-js', async (t) => {
  const app = await startApp(t);
  const path = '/channels/presence-room';
  const room = () => get(app.pusher, path, { info });
  const users = async () => (await get(app.pusher, `${path}/users`)).users.map(({ id }) => id).sort();
  const empty = { occupied: false, subscription_count: 0, user_count: 0 };
  assert.deepEqual(await room(), empty);

  const client = await connect(t, app, '1');
  const echo = await connectEcho(t, app, '1');
  await subscribe(client, 'presence-room');
  await eventually((resolve) => echo.join('room').here(resolve), 'Echo presence subscription');
  assert.deepEqual(await room(), { occupied: true, subscription_count: 2, user_count: 1 });
  assert.deepEqual(await users(), ['1']);
  const other = await connect(t, app, '2');
  await subscribe(other, 'presence-room');
  assert.deepEqual(await users(), ['1', '2']);

  client.unsubscribe('presence-room');
  echo.leave('room');
  other.unsubscribe('presence-room');
  await Promise.all([flushed(client), flushed(echo.connector.pusher), flushed(other)]);
  assert.deepEqual(await room(), empty);
  assert.deepEqual(await users(), []);
});

test('trigger and triggerBatch deliver events and return per-channel and positional attributes', async (t) => {
  const app = await startApp(t);
  const client = await connect(t, app, '1');
  const orders = await subscribe(client, 'orders');
  const room = await subscribe(client, 'presence-room');
  const notices = [nextEvent(orders, 'notice'), nextEvent(room, 'notice')];
  const response = await app.pusher.trigger(['orders', 'presence-room'], 'notice', { ok: true }, {
    info: 'subscription_count,user_count',
  });
  assert.deepEqual(await response.json(), {
    channels: { orders: { subscription_count: 1 }, 'presence-room': { subscription_count: 1, user_count: 1 } },
  });
  assert.deepEqual(await Promise.all(notices), [{ ok: true }, { ok: true }]);

  const deliveries = [nextEvent(orders, 'paid'), nextEvent(room, 'hello'), nextEvent(room, 'update')];
  const batch = await app.pusher.triggerBatch([
    { channel: 'orders', name: 'paid', data: { id: 1 }, info: 'subscription_count' },
    { channel: 'presence-room', name: 'hello', data: { id: 2 } },
    { channel: 'presence-room', name: 'update', data: { id: 3 }, info },
  ]);
  assert.deepEqual(await batch.json(), {
    batch: [{ subscription_count: 1 }, {}, { subscription_count: 1, user_count: 1 }],
  });
  assert.deepEqual(await Promise.all(deliveries), [{ id: 1 }, { id: 2 }, { id: 3 }]);
});

test('channel queries reject user_count outside presence and unknown attributes', async (t) => {
  const { pusher } = await startApp(t);
  await assert.rejects(pusher.get({ path: '/channels', params: { info: 'user_count' } }), { status: 400 });
  await assert.rejects(pusher.get({ path: '/channels/orders', params: { info: 'user_count' } }), { status: 400 });
  await assert.rejects(pusher.get({ path: '/channels', params: { info: 'unknown' } }), { status: 400 });
});
