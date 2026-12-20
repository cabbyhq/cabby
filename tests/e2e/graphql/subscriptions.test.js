import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import test from 'node:test';
import { createClient } from 'graphql-ws';
import { Cabby, HOST } from '../pusher/support/cabby.js';

async function subscribe(t, cabby, extensions) {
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
    extensions,
  });
  const first = results.next();
  await Promise.race([ready.promise, first]);
  return { first, results };
}

async function publish(cabby, data) {
  const response = await fetch(cabby.url + '/_broadcast', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ stream: 'scores', data: JSON.stringify(data) }),
  });
  assert.equal(response.status, 201);
}

test('graphql-ws receives a direct stream and completes the operation', async (t) => {
  const cabby = await Cabby.start('--graphql', '--noauth', '--public_streams');
  const { first, results } = await subscribe(t, cabby, { stream: 'scores' });
  const data = { data: { score: 42 } };
  await publish(cabby, data);
  assert.deepEqual(await first, { value: data, done: false });
  await results.return();
  assert.equal((await results.next()).done, true);
});

test('GraphqlChannel skips the initial placeholder and streams RPC results', async (t) => {
  const commands = [];
  const rpc = createServer(async (req, res) => {
    const response = { status: 1 };
    if (req.url === '/connect') response.identifiers = '{}';
    if (req.url === '/command') {
      let body = '';
      for await (const chunk of req) body += chunk;
      const message = JSON.parse(body);
      commands.push(message);
      if (message.command === 'message') {
        response.streams = ['scores'];
        response.transmissions = [JSON.stringify({
          identifier: message.identifier,
          message: { result: { data: null }, more: true },
        })];
      }
    }
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify(response));
  }).listen(0, HOST);
  await once(rpc, 'listening');
  t.after(() => rpc.close());
  const cabby = await Cabby.start('--graphql', '--norpc=false',
    '--rpc_impl=http', `--rpc_host=http://${HOST}:${rpc.address().port}`);
  const { first, results } = await subscribe(t, cabby);
  assert.deepEqual(commands.map((c) => c.command), ['subscribe', 'message']);
  assert.equal(JSON.parse(commands[0].identifier).channel, 'GraphqlChannel');
  assert.equal(commands[0].identifier, commands[1].identifier);
  assert.deepEqual(JSON.parse(commands[1].data), { action: 'execute', query: 'subscription { score }' });
  const result = { data: { score: 42 } };
  await publish(cabby, { result, more: true });
  assert.deepEqual(await first, { value: result, done: false });
  await publish(cabby, { more: false });
  assert.equal((await results.next()).done, true);
  assert.equal(commands[2].command, 'unsubscribe');
  assert.equal(commands[2].identifier, commands[0].identifier);
});
