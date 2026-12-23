import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { test } from 'node:test';
import { APP_ID } from './support/cabby.js';
import { presenceUserIds, signedRequest } from './support/app.js';
import { connect, eventually, flushed, nextEvent, record, subscribe } from './support/clients.js';
import { startApp } from './support/sdk.js';

// When the server closes a WebSocket, pusher-js closes it as well, and Node's WebSocket then
// waits 30 s for an answer. That timer must not keep this file's process alive after its tests.
const { setTimeout: startTimer } = globalThis;
globalThis.setTimeout = (callback, delay, ...args) => {
  const timer = startTimer(callback, delay, ...args);
  if (delay === 30_000) timer.unref();
  return timer;
};

/** The pusher-js options of a client whose `userData` pusher-http-node signs. */
const asUser = (app, userData) => ({
  userAuthentication: {
    customHandler: ({ socketId }, done) => done(null, app.pusher.authenticateUser(socketId, userData)),
  },
});

/** A pusher-js client signed in with `userData`, with other pusher-js `options` if given. */
async function connectUser(t, app, userData, options = {}) {
  const client = await connect(t, app, userData.id, { ...asUser(app, userData), ...options });
  await signIn(client);
  return client;
}

/** Signs `client` in; resolves once it is, and Cabby has handled what pusher-js sent then. */
async function signIn(client) {
  const signedIn = nextEvent(client, 'pusher:signin_success');
  client.signin();
  await signedIn;
  await flushed(client);
}

/** Resolves once `client` is disconnected, with the errors its connection reported. */
async function disconnected(client) {
  const errors = record(client.connection, 'error');
  await nextEvent(client.connection, 'disconnected');
  return errors;
}

const UNAUTHORIZED = { code: 4009, message: 'Connection is unauthorized: invalid signature' };

test('sendToUser reaches every connection of the user, and nobody else', async (t) => {
  const app = await startApp(t);
  const ada = { id: 'ada@example.com', user_info: { name: 'Ada <L&L>' } };
  const first = await connectUser(t, app, ada);
  const second = await connectUser(t, app, ada);
  const other = await connectUser(t, app, { id: 'grace@example.com' });
  const anonymous = await connect(t, app, '1');
  assert.deepEqual(first.user.user_data, ada);
  assert.equal(first.user.serverToUserChannel.subscribed, true);

  const all = [first, second].map((client) => record(client.user, 'notice'));
  const others = [record(other.user, 'notice'), record(other, 'notice'), record(anonymous, 'notice')];
  const received = Promise.all([first, second].map((client) => nextEvent(client.user, 'last')));
  assert.equal((await app.pusher.sendToUser(ada.id, 'notice', { n: 1 })).status, 200);
  await app.pusher.sendToUser(ada.id, 'last', 'text');
  assert.deepEqual(await received, ['text', 'text']);
  await Promise.all([other, anonymous].map(flushed));
  assert.deepEqual(all, [[{ n: 1 }], [{ n: 1 }]]);
  assert.deepEqual(others, [[], [], []]);
});

test('an event posted for a user by id reaches pusher.user', async (t) => {
  const app = await startApp(t);
  const client = await connectUser(t, app, { id: 'a b/c' });
  const received = nextEvent(client.user, 'direct');
  const body = { name: 'direct', data: JSON.stringify({ n: 2 }) };
  // pusher-http-node signs the path as it is given, and fetch escapes the blank.
  const res = await app.pusher.post({ path: '/users/a b/c/events', body });
  assert.deepEqual(await res.json(), {});
  assert.deepEqual(await received, { n: 2 });
});

test('terminateUserConnections disconnects the user for good, and nobody else', async (t) => {
  const app = await startApp(t);
  const users = await Promise.all([1, 2].map(() => connectUser(t, app, { id: '42' })));
  const other = await connectUser(t, app, { id: '4' });
  const anonymous = await connect(t, app, '1');

  const ended = Promise.all(users.map(disconnected));
  const res = await app.pusher.terminateUserConnections('42');
  assert.equal(res.status, 200);
  assert.deepEqual(await res.json(), {});
  for (const errors of await ended) {
    assert.deepEqual(errors[0], { type: 'PusherError', data: { message: 'remote', code: 4009 } });
  }
  // pusher-js reconnects within a second when it does.
  await eventually((resolve) => setTimeout(resolve, 1_500), 'pause');
  assert.deepEqual(users.map((client) => client.connection.state), ['disconnected', 'disconnected']);
  await Promise.all([other, anonymous].map(flushed));

  // The user may connect and sign in again.
  const back = nextEvent(users[0], 'pusher:signin_success');
  users[0].connect();
  await back;
  const received = nextEvent(users[0].user, 'welcome-back');
  await app.pusher.sendToUser('42', 'welcome-back', {});
  assert.deepEqual(await received, {});
});

test('a sign-in with a bad signature disconnects the client for good', async (t) => {
  const app = await startApp(t);
  const client = await connect(t, app, '1', {
    userAuthentication: {
      customHandler: (_, done) => done(null, app.pusher.authenticateUser('1.1', { id: '42' })),
    },
  });
  const ended = disconnected(client);
  client.signin();
  assert.deepEqual((await ended)[0], { type: 'PusherError', data: UNAUTHORIZED });
  assert.equal(client.user.user_data, null);
});

test('a signed-in client joins a presence channel as its user', async (t) => {
  const app = await startApp(t);
  const explicit = await connectUser(t, app, { id: '42' }, {
    channelAuthorization: {
      customHandler: ({ socketId, channelName }, done) =>
        done(null, app.pusher.authorizeChannel(socketId, channelName, { user_id: '7', user_info: { name: 'Eve' } })),
    },
  });
  const channelOnly = {
    channelAuthorization: {
      customHandler: ({ socketId, channelName }, done) => done(null, app.pusher.authorizeChannel(socketId, channelName)),
    },
  };
  const ada = await connectUser(t, app, { id: 'ada', user_info: { name: 'Ada <L&L>' } }, channelOnly);
  const plain = await connectUser(t, app, { id: 'plain' }, channelOnly);

  const watched = await subscribe(explicit, 'presence-room');
  assert.deepEqual(watched.members.me, { id: '7', info: { name: 'Eve' } });
  const added = nextEvent(watched, 'pusher:member_added');
  const room = await subscribe(ada, 'presence-room');
  assert.deepEqual(room.members.me, { id: 'ada', info: { name: 'Ada <L&L>' } });
  assert.deepEqual(await added, { id: 'ada', info: { name: 'Ada <L&L>' } });
  const { members } = await subscribe(plain, 'presence-room');
  assert.equal(members.count, 3);
  assert.equal(members.me.id, 'plain');
  assert.deepEqual(await presenceUserIds(app.cabby, 'presence-room'), ['7', 'ada', 'plain']);
});

test('signing in works with no command token left', async (t) => {
  const app = await startApp(t, '--client_command_rate=1', '--client_command_burst=1');
  const client = await connect(t, app, '42', asUser(app, { id: '42' }));
  await subscribe(client, 'takes-the-token');
  const signedIn = nextEvent(client, 'pusher:signin_success');
  client.signin();
  await signedIn;
  await nextEvent(client.user.serverToUserChannel, 'pusher:subscription_succeeded');
  await client.user.signinDonePromise;
  const received = nextEvent(client.user, 'notice');
  await app.pusher.sendToUser('42', 'notice', { n: 1 });
  assert.deepEqual(await received, { n: 1 });
});

test('a sign-in over the subscription limit disconnects the client for good', async (t) => {
  const app = await startApp(t, '--max_subscriptions_per_session=1');
  const client = await connect(t, app, '42', asUser(app, { id: '42' }));
  await subscribe(client, 'takes-the-place');
  const ended = disconnected(client);
  client.signin();
  const data = { code: 4009, message: 'Connection is unauthorized: too many subscriptions' };
  assert.deepEqual((await ended)[0], { type: 'PusherError', data });
  await client.user.signinDonePromise;
  assert.equal(client.user.user_data, null);
});

test('a client signs in again after a restart', async (t) => {
  const app = await startApp(t);
  const client = await connectUser(t, app, { id: '42' });
  const signedIn = nextEvent(client, 'pusher:signin_success', 15_000);
  await app.cabby.restart();
  await signedIn;
  const received = nextEvent(client.user, 'after-restart');
  await app.pusher.sendToUser('42', 'after-restart', {});
  assert.deepEqual(await received, {});
});

test('no other subscription gets the events of a user', async (t) => {
  const app = await startApp(t, '--public', '--sse', '--ds');
  const user = await connectUser(t, app, { id: '42' });
  const stream = `_cabby_pusher_user:${createHash('sha256').update('42').digest('hex')}`;
  const other = await connectUser(t, app, { id: '4' });

  const reserved = ['#server-to-user-42', stream];
  for (const channel of reserved) {
    const refused = nextEvent(other.connection, 'error');
    other.send_event('pusher:subscribe', { channel, auth: '' });
    assert.deepEqual(await refused, { type: 'PusherError', data: { message: 'rejected', code: 4009 } });
  }

  const cable = new WebSocket(`${app.cabby.url.replace('http', 'ws')}/cable`, 'actioncable-v1-json');
  t.after(() => cable.close());
  await new Promise((resolve) => cable.addEventListener('open', resolve));
  for (const name of reserved) {
    const identifier = JSON.stringify({ channel: '$pubsub', stream_name: name });
    const reply = eventually((resolve) => {
      cable.addEventListener('message', ({ data }) => {
        const message = JSON.parse(data);
        if (message.identifier === identifier) resolve(message.type);
      });
    }, 'answer to the subscription');
    cable.send(JSON.stringify({ command: 'subscribe', identifier }));
    assert.equal(await reply, 'reject_subscription');
  }

  // Server-sent events and Durable Streams: any other stream is served.
  const status = async (path) => {
    const res = await fetch(`${app.cabby.url}${path}`, { signal: AbortSignal.timeout(5_000) });
    await res.body.cancel();
    return res.status;
  };
  const chat = await fetch(`${app.cabby.url}/events?stream=chat`, { signal: AbortSignal.timeout(5_000) });
  assert.equal(chat.status, 200);
  await chat.body.cancel();
  assert.equal(await status('/ds/chat?offset=-1'), 200);
  for (const name of reserved.map(encodeURIComponent)) {
    assert.equal(await status(`/events?stream=${name}`), 400);
    for (const query of ['?offset=-1', '?offset=now&live=sse', '?offset=now&live=long-poll']) {
      assert.equal(await status(`/ds/${name}${query}`), 401);
    }
  }

  const event = JSON.stringify({ name: 'forged', data: '{}', channel: stream });
  const res = await signedRequest(app.cabby, 'POST', `/apps/${APP_ID}/events`, { body: event });
  assert.equal(res.status, 400);

  const received = nextEvent(user.user, 'private');
  await app.pusher.sendToUser('42', 'private', {});
  await received;
});
