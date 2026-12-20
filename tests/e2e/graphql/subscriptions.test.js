import assert from 'node:assert/strict';
import test from 'node:test';
import { createClient } from 'graphql-ws';
import { Cabby } from '../pusher/support/cabby.js';

test('graphql-ws receives a live GraphQL result and completes the operation', async (t) => {
  const cabby = await Cabby.start('--graphql', '--noauth', '--public_streams');
  t.after(() => cabby.stop());
  const ready = Promise.withResolvers();
  const client = createClient({
    url: cabby.url.replace('http:', 'ws:') + '/graphql',
    retryAttempts: 0,
    on: {
      connected(socket) {
        assert.equal(socket.protocol, 'graphql-transport-ws');
        // The client sends subscribe in a microtask after connection_ack.
        // A pong on the same socket tells us Cabby processed that subscribe.
        setImmediate(() => socket.send(JSON.stringify({ type: 'ping' })));
      },
      pong(received) {
        if (received) ready.resolve();
      },
      error: ready.reject,
    },
  });
  t.after(() => client.dispose());
  const results = client.iterate({
    query: 'subscription { score }',
    extensions: { stream: 'scores' },
  });
  const first = results.next();
  await Promise.race([ready.promise, first]);
  const data = { data: { score: 42 } };
  const response = await fetch(cabby.url + '/_broadcast', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ stream: 'scores', data: JSON.stringify(data) }),
  });
  assert.equal(response.status, 201);
  assert.deepEqual(await first, { value: data, done: false });
  await results.return();
  assert.equal((await results.next()).done, true);
});
