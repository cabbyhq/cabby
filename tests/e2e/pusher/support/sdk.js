import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { buffer } from 'node:stream/consumers';
import Pusher from 'pusher';
import { member, startAuthEndpoint } from './app.js';
import { APP_ID, APP_KEY, APP_SECRET, Cabby, HOST } from './cabby.js';

// Derives the shared secrets of `private-encrypted-` channels; only the app has it.
const ENCRYPTION_KEY = Buffer.alloc(32, 7).toString('base64');

/** A fresh app whose authorization endpoint and REST calls use pusher-http-node. */
export async function startApp(t, ...args) {
  const cabby = await Cabby.start(...args);
  t.after(() => cabby.stop());
  const pusher = new Pusher({
    appId: APP_ID, key: APP_KEY, secret: APP_SECRET, host: HOST, port: cabby.port, useTLS: false,
    encryptionMasterKeyBase64: ENCRYPTION_KEY,
  });
  const auth = await startAuthEndpoint((socketId, channel, user) =>
    pusher.authorizeChannel(socketId, channel, channel.startsWith('presence-') ? member(user) : undefined),
  );
  t.after(auth.close);
  return { cabby, pusher, endpoint: auth.url };
}

/** Queue HTTP statuses or (req, res) handlers. Acknowledge subsequent batches with 200. */
export async function startWebhookApp(t, { replies = [], allowLocal = true, args = [] } = {}) {
  const receiver = createServer().listen(0, HOST);
  await once(receiver, 'listening');
  const requests = [];
  let verificationError;
  const url = `http://${HOST}:${receiver.address().port}/hook`;
  let app;
  try {
    app = await startApp(
      t,
      `--pusher_webhook_url=${url}`,
      '--metrics_http=/metrics',
      ...(allowLocal ? ['--pusher_webhook_allow_private_ips'] : []),
      ...args,
    );
  } catch (error) {
    receiver.close();
    throw error;
  }

  receiver.on('request', async (req, res) => {
    try {
      const rawBody = (await buffer(req)).toString();
      const { headers } = req;
      const hook = app.pusher.webhook({ headers, rawBody });
      assert.equal(hook.isValid(), true);
      assert.equal(req.method, 'POST');
      assert.equal(req.url, '/hook');
      assert.equal(headers['x-pusher-key'], APP_KEY);
      const signature = headers['x-pusher-signature'];
      assert.match(signature, /^[a-f0-9]{64}$/);
      const time = hook.getTime().getTime();
      assert.equal(time, hook.getData().time_ms);
      assert.ok(Math.abs(Date.now() - time) < 10_000);
      const events = hook.getEvents();
      assert.ok(Array.isArray(events) && events.length > 0);
      requests.push({ rawBody, signature, events });

      const reply = replies.shift() ?? 200;
      if (typeof reply === 'function') await reply(req, res);
      else res.writeHead(reply).end();
    } catch (error) {
      verificationError ??= error;
      res.writeHead(400).end();
    }
  });
  // Check even requests arriving during shutdown, including unexpected redirects.
  t.after(async () => {
    await new Promise((resolve) => receiver.close(resolve));
    if (verificationError) throw verificationError;
  });
  return { ...app, requests, events: () => requests.flatMap((request) => request.events) };
}
