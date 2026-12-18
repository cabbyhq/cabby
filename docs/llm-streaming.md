# Resumable LLM Token Streaming (Node.js & TypeScript)

Streaming AI responses directly from an HTTP handler ties the model call to a single browser
connection. If the visitor reloads the page, switches tabs on mobile, or hits a proxy timeout,
the response stops mid-sentence.

Put Cabby between your backend and the browser instead:

1. Your backend creates a run ID, kicks off model generation asynchronously (or in a worker /
   background task) and posts each token chunk to Cabby's `/_broadcast` endpoint.
2. Cabby stores the stream in its broker (SQLite on one node, Redis or PostgreSQL across nodes)
   and fans it out to any connected tab over **Durable Streams** (`/ds`) or **Server-Sent
   Events** (`/events`).
3. If the visitor reloads, opens the same conversation on a second device, or loses signal, the
   browser resumes from its last offset and receives every missed token in order.

## 1. Run Cabby

Start Cabby standalone with Durable Streams (`--ds --ds_skip_auth`), SSE (`--sse`), and the
SQLite broker. Raise `--history_limit` and `--history_ttl` so long completions fit in stream
history (the defaults are 100 messages and 300 seconds):

```sh
export CABBY_SECRET=$(openssl rand -hex 32)
export CABBY_BROADCAST_KEY=$(openssl rand -hex 32)

cabby --norpc --noauth --ds --ds_skip_auth --sse \
  --secret="${CABBY_SECRET:?set CABBY_SECRET}" \
  --broadcast_key="${CABBY_BROADCAST_KEY:?set CABBY_BROADCAST_KEY}" \
  --broadcast_adapter=http --http_broadcast_port=8090 \
  --allowed_origins=https://app.example.com \
  --broker=sqlite --sqlite_path=/var/lib/cabby/cabby.db \
  --history_limit=2000 --history_ttl=1800
```

- `--ds_skip_auth` authorizes Durable Streams requests purely by the HMAC-signed stream name
  (`?signed=...` or `X-Signed`), with no RPC callback.
- Keep port `8090` (`/_broadcast`) on your private network and expose port `8080` (`/ds` and
  `/events`) through a TLS reverse proxy with proxy buffering disabled (`proxy_buffering off` in
  Nginx).
- For multi-node deployments, replace the two SQLite flags with
  `--broker=redis --redis_url=redis://redis.internal:6379/0` or
  `--broker=postgres --postgres_url=postgres://...`.

## 2. Sign streams and publish token chunks (Node.js / TypeScript)

No SDK is required. Sign the stream name with HMAC-SHA256 using `CABBY_SECRET` and post chunks to
`/_broadcast` with `CABBY_BROADCAST_KEY`:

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

export async function publishChunk(stream: string, payload: unknown): Promise<void> {
  const res = await fetch(BROADCAST_URL, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${BROADCAST_KEY}`,
    },
    body: JSON.stringify({ stream, data: JSON.stringify(payload) }),
  })
  if (!res.ok) throw new Error(`Cabby broadcast failed: ${res.status}`)
}
```

When the user submits a prompt, return the `runId` and `signedStream` immediately and run
generation in the background (or enqueue it on your job worker). Flush small batches (for
example every ~40 ms or per sentence/chunk) to keep history compact:

```ts
// routes/runs.ts (Express, Fastify, Hono, or Next.js Route Handler)
import { randomUUID } from "node:crypto"
import { publishChunk, signStream } from "./cabby.js"

export async function startRun(prompt: string) {
  const runId = randomUUID()
  const stream = `runs/${runId}`
  const signedStream = signStream(stream)

  // Start generation detached from the HTTP request lifecycle:
  void streamModelToCabby(stream, prompt).catch(async (err) => {
    await publishChunk(stream, { type: "error", message: String(err?.message ?? "generation failed") })
  })

  return { runId, stream, signedStream }
}

async function streamModelToCabby(stream: string, prompt: string) {
  let buffer = ""
  let lastFlush = Date.now()

  // Works with OpenAI, Anthropic, Gemini, Vercel AI SDK, or any AsyncIterable<string>:
  for await (const delta of generateTokens(prompt)) {
    buffer += delta
    if (buffer.length >= 64 || Date.now() - lastFlush >= 40) {
      await publishChunk(stream, { type: "delta", text: buffer })
      buffer = ""
      lastFlush = Date.now()
    }
  }
  if (buffer.length > 0) {
    await publishChunk(stream, { type: "delta", text: buffer })
  }
  await publishChunk(stream, { type: "done" })
}
```

Because publishing is plain HTTP, `streamModelToCabby` also works from serverless workers, queue
consumers, or a separate Python/Go inference service sharing the same `CABBY_BROADCAST_KEY`.

## 3. Resume cleanly in the browser with Durable Streams

Durable Streams give the client an explicit cursor (`Stream-Next-Offset`). Store the cursor in
`sessionStorage` (or component state) and pass `offset=-1` on the first load to replay from the
beginning of the run.

With `live=sse`, Cabby streams `data` events (JSON arrays of chunks) followed by `control` events
carrying `streamNextOffset`. Each connection lasts up to `--ds_sse_ttl` seconds (default 60) and
reconnects cleanly from the saved offset:

```ts
// client/streamRun.ts
export type RunChunk =
  | { type: "delta"; text: string }
  | { type: "done" }
  | { type: "error"; message: string }

export function subscribeRun(
  baseUrl: string,
  stream: string,
  signedStream: string,
  onChunk: (chunk: RunChunk) => void,
): () => void {
  const storageKey = `cabby:offset:${stream}`
  let offset = sessionStorage.getItem(storageKey) ?? "-1"
  let closed = false
  let source: EventSource | null = null

  function connect() {
    if (closed) return
    const params = new URLSearchParams({
      offset,
      live: "sse",
      signed: signedStream,
    })
    source = new EventSource(`${baseUrl}/ds/${stream}?${params}`)

    source.addEventListener("data", (event) => {
      const items = JSON.parse((event as MessageEvent).data) as RunChunk[]
      for (const item of items) {
        onChunk(item)
        if (item.type === "done" || item.type === "error") {
          closed = true
          sessionStorage.removeItem(storageKey)
          source?.close()
        }
      }
    })

    source.addEventListener("control", (event) => {
      const ctrl = JSON.parse((event as MessageEvent).data) as { streamNextOffset?: string }
      if (ctrl.streamNextOffset) {
        offset = ctrl.streamNextOffset
        sessionStorage.setItem(storageKey, offset)
      }
    })

    source.onerror = () => {
      source?.close()
      if (!closed) setTimeout(connect, 500)
    }
  }

  connect()
  return () => {
    closed = true
    source?.close()
  }
}
```

After a page reload, the saved offset skips text the page already rendered. If your page does not
persist that text locally, clear the saved offset before calling `subscribeRun` so the full reply
replays from the start.

### Long-polling mode (strict proxies or non-browser clients)

If a client cannot keep an SSE stream open, replace `live=sse` with `live=long-poll`. Cabby
returns `200` with a JSON array of new chunks and the updated `Stream-Next-Offset` header, or
`204` after `--ds_poll_interval` seconds (default 10) when no new chunks arrived:

```sh
curl -i "https://cable.example.com/ds/runs/abc?offset=-1&live=long-poll&signed=$SIGNED"
```

### Plain SSE (`EventSource` + `Last-Event-ID`)

If you prefer standard SSE without explicit offset tracking, connect to `/events` with `raw=true`
and `history_since`:

```ts
const url = new URL("https://cable.example.com/events")
url.searchParams.set("signed_stream", signedStream)
url.searchParams.set("raw", "true")
url.searchParams.set("history_since", String(startedAtUnixSeconds))

const events = new EventSource(url)
events.onmessage = (event) => {
  const chunk = JSON.parse(event.data) as RunChunk
  // Browser automatically sends Last-Event-ID on reconnect.
  if (chunk.type === "done" || chunk.type === "error") events.close()
}
```

## Production checklist

- **Persist final replies in your database:** Cabby's broker holds bounded recent history
  (`--history_limit` and `--history_ttl`) for in-flight recovery and reloads, not permanent
  archival storage. Write the completed text to your own database once generation finishes.
- **Buffer small tokens:** LLM APIs often emit 1–4 character tokens. Batching every 30–50 ms
  reduces HTTP POST overhead and keeps `--history_limit` well above a full reply.
- **Disable proxy buffering:** set `proxy_buffering off;` (Nginx) or equivalent on `/ds` and
  `/events` so chunks flush immediately.
- **Set `--allowed_origins`:** include your app's exact origin (`https://app.example.com`) so
  cross-origin browser requests are restricted to your site.
