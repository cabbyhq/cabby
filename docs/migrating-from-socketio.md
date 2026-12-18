# Migrating from Socket.IO

Socket.IO uses its own Engine.IO framing and handshake protocol, so a `socket.io-client` cannot
connect directly to Cabby. Migrating replaces the Socket.IO server and client with Cabby and
either `@cabby/web` / `@anycable/web` (recommended when you want built-in message replay,
presence and whispers) or `pusher-js` (if you want Pusher-compatible rooms and webhooks).

Your backend stops holding long-lived WebSocket connections and sticky sessions. It authorizes
subscriptions by signing stream names (or via HTTP/gRPC RPC) and publishes messages with a plain
HTTP POST.

## Concept mapping

| Socket.IO | Cabby |
|---|---|
| `io.to("room:42").emit("msg", data)` | HTTP `POST /_broadcast` to stream `room:42` |
| `socket.to("room:42").emit("msg", data)` (exclude sender) | `POST /_broadcast` with `meta.exclude_socket` set to the sender's session ID |
| `socket.join("room:42")` | Client subscribes to a signed stream `signStream("room:42")` |
| Namespaces (`/admin`, `/chat`) | Stream prefixes (`admin:...`, `chat:...`) or distinct RPC channels |
| `connectionStateRecovery` (in-memory only by default) | Broker history (`--broker=sqlite`, `redis`, `postgres`, or `nats`) + automatic session restore |
| `io.in("room:42").fetchSockets()` | Built-in presence (`channel.presence.join(...)`, `info()`) |
| Volatile / ephemeral typing indicators | Whispers (`channel.whisper(...)`, no backend round trip) |
| HTTP long-polling fallback (Engine.IO) | Bidirectional HTTP long polling (`--poll`, `@cabby/web/long-polling`) |
| Client-to-server events with acks | Normal HTTP `POST` to your API (which broadcasts to Cabby), or Action Cable RPC `perform(...)` |
| Redis adapter (`@socket.io/redis-adapter`) + sticky sessions | `--broker=redis` (no sticky sessions required for WebSockets) |

## 1. Run Cabby

Start Cabby in standalone mode with signed streams, SQLite history (so reconnects recover missed
messages across server restarts), and optional HTTP long-polling fallback (`--poll`):

```sh
export CABBY_SECRET=$(openssl rand -hex 32)
export CABBY_BROADCAST_KEY=$(openssl rand -hex 32)

cabby --norpc --noauth --poll --streams_whisper \
  --secret="${CABBY_SECRET:?set CABBY_SECRET}" \
  --broadcast_key="${CABBY_BROADCAST_KEY:?set CABBY_BROADCAST_KEY}" \
  --broadcast_adapter=http --http_broadcast_port=8090 \
  --allowed_origins=https://app.example.com \
  --broker=sqlite --sqlite_path=/var/lib/cabby/cabby.db
```

- `--streams_whisper` lets subscribers of a signed stream send each other whispers, such as typing
  indicators.

- Put a TLS reverse proxy in front forwarding `/cable` (WebSocket) and `/lp` (long polling) to
  `http://127.0.0.1:8080`. Keep port `8090` (`/_broadcast`) on your private network.
- For multiple Cabby nodes, swap `--broker=sqlite --sqlite_path=...` for
  `--broker=redis --redis_url=redis://redis.internal:6379/0` ([Redis broker](redis-broker.md)).
  WebSocket connections need no sticky sessions; if you enable `--poll` across multiple nodes,
  keep sticky routing on `/lp` or run `/lp` on a single node.

## 2. Replace the Socket.IO server in Node.js / TypeScript

Instead of attaching `new Server(httpServer)` and tracking rooms in memory, your backend exposes
two small operations: sign a stream name after checking permissions, and POST broadcasts to
Cabby.

```ts
// cabby.ts
import { createHmac } from "node:crypto"

const SECRET = process.env.CABBY_SECRET
const BROADCAST_KEY = process.env.CABBY_BROADCAST_KEY
if (!SECRET || !BROADCAST_KEY) {
  throw new Error("Set CABBY_SECRET and CABBY_BROADCAST_KEY")
}
const BROADCAST_URL = process.env.CABBY_BROADCAST_URL ?? "http://127.0.0.1:8090/_broadcast"

export function signStream(stream: string): string {
  const encoded = Buffer.from(JSON.stringify(stream)).toString("base64")
  const digest = createHmac("sha256", SECRET!).update(encoded).digest("hex")
  return `${encoded}--${digest}`
}

export async function broadcast(
  stream: string,
  payload: unknown,
  excludeSocket?: string,
): Promise<void> {
  const body: Record<string, unknown> = {
    stream,
    data: JSON.stringify(payload),
  }
  if (excludeSocket) {
    body.meta = { exclude_socket: excludeSocket }
  }

  const res = await fetch(BROADCAST_URL, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${BROADCAST_KEY}`,
    },
    body: JSON.stringify(body),
  })
  if (!res.ok) throw new Error(`Cabby broadcast failed: ${res.status}`)
}
```

Your HTTP route replaces `socket.on("chat:send", ...)` and `socket.join(...)`:

```ts
// After checking that req.user may access roomId:
app.get("/api/rooms/:id/token", requireAuth, (req, res) => {
  res.json({ signedStream: signStream(`room:${req.params.id}`) })
})

app.post("/api/rooms/:id/messages", requireAuth, async (req, res) => {
  const message = await saveMessage(req.params.id, req.user.id, req.body.text)
  const senderSocket = req.header("X-Socket-ID") ?? undefined
  await broadcast(`room:${req.params.id}`, { event: "message", message }, senderSocket)
  res.status(201).json(message)
})
```

## 3. Replace `socket.io-client` in the browser

Install `@anycable/web` (or use `@cabby/web`):

```sh
npm install @anycable/web
```

Name the `actioncable-v1-ext-json` protocol when you create the cable so sessions restore and
missed messages replay:

```ts
import { createCable } from "@anycable/web"

const cable = createCable("wss://cable.example.com/cable", {
  protocol: "actioncable-v1-ext-json",
})

const { signedStream } = await fetch(`/api/rooms/${roomId}/token`).then((r) => r.json())
const room = cable.streamFromSigned(signedStream)

room.on("message", (msg) => {
  console.log("received:", msg)
})

// Send a message through your normal HTTP API, excluding this tab if desired:
async function sendMessage(text: string) {
  await fetch(`/api/rooms/${roomId}/messages`, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      ...(cable.sessionId ? { "X-Socket-ID": cable.sessionId.split("--")[0] } : {}),
    },
    body: JSON.stringify({ text }),
  })
}

// Ephemeral typing indicator (no backend round trip):
await room.whisper({ typing: true, user: currentUser.name })
```

When a laptop sleeps or a mobile network drops, the client reconnects automatically, restores its
session and replays every message published while it was offline (within `--history_limit` and
`--history_ttl`).

## Choosing between Action Cable streams and Pusher mode

- Use **signed streams + `@cabby/web` / `@anycable/web`** (above) when you want automatic
  disconnect recovery, message history replay, binary MessagePack/Protobuf frames, or HTTP long
  polling.
- Use **Pusher mode + `pusher-js`** ([Migrating from Pusher or Soketi](migrating-from-pusher.md))
  if you want webhooks (`channel_occupied`, `channel_vacated`, `member_added`, `member_removed`)
  or already have teams using `pusher-js` / Laravel Echo.
- Use **SSE or Durable Streams** ([Resumable LLM token streaming](llm-streaming.md)) for
  one-way streams such as AI replies, build logs and job progress.
