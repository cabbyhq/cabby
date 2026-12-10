import assert from 'node:assert/strict';
import { test } from 'node:test';
import { APP_ID } from './support/cabby.js';
import { presenceUserIds, signedRequest } from './support/app.js';
import { useServer } from './support/clients.js';

const server = useServer();
const event = JSON.stringify({ name: 'e', channel: 'chat', data: '{}' });

test('query parameters signed as the Pusher server libraries sign them are accepted', async () => {
  const params = { filter_by_prefix: 'presence-', info: 'user_count,subscription_count' };
  assert.deepEqual(await presenceUserIds(server.cabby, 'presence-nobody', params), []);
});

test('a query parameter left out of the signature is refused with 401', async () => {
  const res = await signedRequest(server.cabby, 'POST', `/apps/${APP_ID}/events`, {
    body: event,
    unsigned: { info: 'user_count' },
  });
  assert.equal(res.status, 401);
});

test('another auth_key or auth_version is refused with 401', async () => {
  for (const params of [{ auth_key: 'another-key' }, { auth_version: '2.0' }]) {
    const res = await signedRequest(server.cabby, 'POST', `/apps/${APP_ID}/events`, { body: event, params });
    assert.equal(res.status, 401, JSON.stringify(params));
  }
});

test('a path that is not an endpoint is 404', async () => {
  const res = await signedRequest(server.cabby, 'POST', `/apps/${APP_ID}/anything`, { body: event });
  assert.equal(res.status, 404);
});

test('an event with more than 100 channels is refused with 400', async () => {
  const channels = Array.from({ length: 101 }, (_, i) => `c${i}`);
  const body = JSON.stringify({ name: 'e', channels, data: '{}' });
  const res = await signedRequest(server.cabby, 'POST', `/apps/${APP_ID}/events`, { body });
  assert.equal(res.status, 400);
  assert.equal(await res.text(), 'Too many channels (101 > 100)');
});
