"use strict";

(() => {
  const base = document.body.dataset.base;
  const $ = (id) => document.getElementById(id);
  const MAX_ROWS = 500;
  const PROTOCOLS = { action_cable: "Action Cable", pusher: "Pusher", sse: "SSE", ds: "Durable Streams", poll: "Long polling", stream: "Stream" };

  let source = null;
  let runId = null;
  let lastId = 0;
  let retryDelay = 0;
  let paused = false;
  let signedIn = false;
  let events = [];
  let waiting = [];
  let drawing = false;
  let stream = null;
  let hasPresence = false;
  let totals = null;
  let dropped = 0;
  let streamsTimer = 0;

  // Every value is added as text: nothing a client sent is read as markup.
  const el = (tag, className, text) => {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined) node.textContent = text;
    return node;
  };
  const number = (n) => Number(n || 0).toLocaleString();

  const pretty = (text) => {
    try {
      const value = JSON.parse(text);
      // A Pusher event carries its data as a string of JSON.
      if (value && typeof value === "object" && typeof value.data === "string") {
        try { value.data = JSON.parse(value.data); } catch { /* plain text */ }
      }
      return JSON.stringify(value, null, 2);
    } catch {
      return text;
    }
  };

  const api = async (path, options) => {
    const response = await fetch(base + path, { credentials: "same-origin", ...options });
    const body = await response.json().catch(() => ({}));
    if (response.status === 401 && signedIn) showGate("Your sign-in has ended. Sign in again.");
    if (!response.ok) throw new Error(body.error || `The server answered ${response.status}`);
    return body;
  };
  const post = (path, value) => api(path, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(value ?? {}),
  });

  // --- Theme ---------------------------------------------------------------

  const setTheme = (theme) => {
    document.documentElement.dataset.theme = theme;
    $("theme").textContent = theme === "dark" ? "Light" : "Dark";
  };
  const savedTheme = () => {
    try { return localStorage.getItem("cabby-debug-theme"); } catch { return null; }
  };
  setTheme(savedTheme() || (matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light"));
  $("theme").addEventListener("click", () => {
    const theme = document.documentElement.dataset.theme === "dark" ? "light" : "dark";
    setTheme(theme);
    try { localStorage.setItem("cabby-debug-theme", theme); } catch { /* not kept */ }
  });

  // --- Sign-in -------------------------------------------------------------

  const showGate = (message) => {
    signedIn = false;
    if (source) source.close();
    source = null;
    clearInterval(streamsTimer);
    $("console").hidden = true;
    $("gate").hidden = false;
    $("login-error").textContent = message || "";
    $("login-error").hidden = !message;
    $("secret").value = "";
    $("secret").focus();
  };

  $("login").addEventListener("submit", async (e) => {
    e.preventDefault();
    const button = e.target.querySelector("button");
    button.disabled = true;
    try {
      await post("/login", { secret: $("secret").value });
      await start();
    } catch (error) {
      showGate(error.message);
    } finally {
      button.disabled = false;
    }
  });

  $("logout").addEventListener("click", async () => {
    try {
      await post("/logout");
      showGate();
    } catch (error) {
      setStatus("offline", error.message);
    }
  });

  // --- Snapshot ------------------------------------------------------------

  const duration = (seconds) => {
    const [d, h, m] = [Math.floor(seconds / 86400), Math.floor(seconds / 3600) % 24, Math.floor(seconds / 60) % 60];
    if (d) return `${d}d ${h}h`;
    if (h) return `${h}h ${m}m`;
    return m ? `${m}m ${seconds % 60}s` : `${seconds}s`;
  };

  const showSnapshot = (s) => {
    useRun(s.run_id);
    if (dropped !== s.events.dropped) {
      dropped = s.events.dropped;
      count();
    }
    const counter = (name) => s.counters[name] || 0;
    const now = { at: Date.now(), broadcasts: counter("broadcast_msg_total") };
    $("version").textContent = s.version;
    $("node-id").textContent = s.node_id;
    $("uptime").textContent = duration(s.uptime_seconds);
    $("broker").textContent = s.broker || "none";
    $("protocols").textContent = s.protocols.map((p) => PROTOCOLS[p] || p).join(", ");
    $("m-clients").textContent = number(s.clients);
    $("m-streams").textContent = number(s.streams);
    $("m-broadcasts").textContent = number(now.broadcasts);
    if (totals) {
      const rate = (now.broadcasts - totals.broadcasts) / Math.max(1, (now.at - totals.at) / 1000);
      $("m-broadcasts-note").textContent = `${rate.toFixed(1)} per second`;
    }
    totals = now;
    $("m-clients-note").textContent = `${number(counter("failed_auths_total"))} refused`;
    $("m-rpc").textContent = number(counter("rpc_call_total"));
    $("m-rpc-note").textContent = `${number(counter("rpc_error_total"))} errors`;
    $("m-webhooks").textContent = number(counter("pusher_webhook_sent_total"));
    $("m-webhooks-note").textContent = s.webhooks
      ? `${number(counter("pusher_webhook_failed_total"))} failed, ${number(counter("pusher_webhook_dropped_total"))} dropped`
      : "not configured";
    hasPresence = s.presence;
    const pusher = $("mode").querySelector('option[value="pusher"]');
    pusher.disabled = !s.pusher;
    pusher.textContent = s.pusher ? "Pusher" : "Pusher (not configured)";
  };

  // --- Streams and presence ------------------------------------------------

  const loadStreams = async () => {
    try {
      const { streams, total } = await api(`/api/streams?limit=200&prefix=${encodeURIComponent($("prefix").value)}`);
      $("streams-count").textContent = total > streams.length ? `${streams.length} of ${number(total)}` : number(total);
      $("streams-empty").hidden = streams.length > 0;
      const focused = document.activeElement?.dataset?.stream;
      $("streams").replaceChildren(...streams.map((s) => {
        const item = el("li");
        const button = el("button");
        button.type = "button";
        button.title = s.stream;
        button.dataset.stream = s.stream;
        button.setAttribute("aria-pressed", String(s.stream === stream));
        button.append(
          el("span", "name", s.stream),
          el("span", "protocol", s.kind === "pusher" ? "Pusher" : "Stream"),
          el("span", "count", number(s.subscribers)),
        );
        button.addEventListener("click", () => choose(s));
        item.append(button);
        return item;
      }));
      if (focused !== undefined) {
        [...$("streams").querySelectorAll("button")].find((b) => b.dataset.stream === focused)?.focus();
      }
    } catch { /* the connection status says so */ }
  };

  const choose = (chosen) => {
    stream = chosen.stream;
    for (const button of $("streams").querySelectorAll("button")) {
      button.setAttribute("aria-pressed", String(button.dataset.stream === stream));
    }
    $("target").value = stream;
    $("mode").value = chosen.kind === "pusher" ? "pusher" : "stream";
    showMode();
    loadPresence();
  };

  const loadPresence = async () => {
    const asked = stream;
    const note = $("presence-note");
    note.hidden = false;
    $("presence").replaceChildren();
    $("presence-refresh").hidden = !hasPresence;
    if (!hasPresence) {
      note.textContent = "This server's broker does not keep presence.";
      return;
    }
    note.textContent = "Loading…";
    try {
      const info = await api(`/api/streams/presence?stream=${encodeURIComponent(asked)}`);
      if (asked !== stream) return;
      note.textContent = `${number(info.total)} present on ${asked}${info.truncated ? " (the first ones are shown)" : ""}`;
      $("presence").replaceChildren(...info.records.map((r) => {
        const item = el("li", "", r.id);
        if (r.info !== null && r.info !== undefined) item.append(el("pre", "", JSON.stringify(r.info, null, 2)));
        return item;
      }));
    } catch (error) {
      if (asked === stream) note.textContent = error.message;
    }
  };

  let typing = 0;
  $("prefix").addEventListener("input", () => {
    clearTimeout(typing);
    typing = setTimeout(loadStreams, 200);
  });
  $("presence-refresh").addEventListener("click", loadPresence);

  // --- Events --------------------------------------------------------------

  const matches = (event) => {
    const [kind, protocol] = [$("filter-kind").value, $("filter-protocol").value];
    const text = $("filter-text").value.trim().toLowerCase();
    return (!kind || event.kind === kind)
      && (!protocol || event.protocol === protocol)
      && (!text || [event.channel, event.event, event.summary, event.payload_preview]
        .some((part) => part.toLowerCase().includes(text)));
  };

  const row = (event) => {
    const item = el("li");
    const details = el("details");
    const summary = el("summary");
    const time = el("time", "", new Date(event.ts_ms).toLocaleTimeString([], { hour12: false }));
    time.dateTime = new Date(event.ts_ms).toISOString();
    const what = el("span", "what");
    if (event.channel) what.append(el("span", "channel", event.channel), " ");
    what.append(event.event && event.kind !== "webhook" ? `${event.event} · ${event.summary}` : event.summary);
    summary.append(
      time,
      el("span", `kind kind-${event.kind}`, event.kind),
      el("span", "protocol", PROTOCOLS[event.protocol] || event.protocol),
      what,
    );
    details.append(summary);
    // Formatted only when opened: most rows never are.
    details.addEventListener("toggle", () => {
      details.append(el("p", "", `#${event.id} ${event.summary}`));
      if (event.payload_preview) details.append(el("pre", "", pretty(event.payload_preview)));
      if (event.truncated) details.append(el("p", "muted", "Only the start of the payload is kept."));
    }, { once: true });
    item.append(details);
    return item;
  };

  const count = () => {
    const shown = $("events").childElementCount;
    $("tape-count").textContent = [
      `${number(shown)} shown`,
      paused && waiting.length ? `${number(waiting.length)} waiting` : "",
      dropped ? `${number(dropped)} not recorded` : "",
    ].filter(Boolean).join(", ");
    $("events-empty").hidden = shown > 0;
    $("events-empty").textContent = events.length
      ? "No events match the current filter."
      : "Nothing yet. Events appear here as they happen.";
  };

  const redraw = () => {
    $("events").replaceChildren(...events.filter(matches).reverse().map(row));
    count();
  };

  // Rows are added once per frame, however fast events arrive.
  const draw = () => {
    drawing = false;
    if (paused) return count();
    const added = waiting;
    waiting = [];
    events = events.concat(added).slice(-MAX_ROWS);
    const list = $("events");
    list.prepend(...added.slice(-MAX_ROWS).filter(matches).reverse().map(row));
    while (list.childElementCount > MAX_ROWS) list.lastElementChild.remove();
    count();
  };

  // Event numbers start at one again in every process, which the run tells apart.
  const reset = () => {
    lastId = 0;
    events = [];
    waiting = [];
    totals = null;
    redraw();
  };
  const useRun = (id) => {
    if (id === runId) return;
    runId = id;
    reset();
  };

  const add = (event) => {
    if (event.id <= lastId) return;
    lastId = event.id;
    waiting.push(event);
    if (waiting.length > MAX_ROWS) waiting.shift();
    if (!drawing) {
      drawing = true;
      requestAnimationFrame(draw);
    }
  };

  for (const id of ["filter-kind", "filter-protocol"]) $(id).addEventListener("change", redraw);
  $("filter-text").addEventListener("input", redraw);
  $("clear").addEventListener("click", () => {
    events = [];
    waiting = [];
    redraw();
  });
  $("pause").addEventListener("click", () => {
    paused = !paused;
    $("pause").textContent = paused ? "Resume" : "Pause";
    $("pause").setAttribute("aria-pressed", String(paused));
    if (source) setStatus(source.readyState === EventSource.OPEN ? "live" : "connecting");
    draw();
  });

  // --- Live feed -----------------------------------------------------------

  const RETRY_MS = [3000, 60000];

  const setStatus = (state, text) => {
    const status = $("status");
    status.dataset.state = state === "live" && paused ? "paused" : state;
    status.textContent = text || { live: paused ? "Paused" : "Live", connecting: "Connecting", offline: "Offline" }[state];
  };

  const connect = () => {
    if (source) source.close();
    setStatus("connecting");
    const feed = new EventSource(`${base}/api/stream?after=${encodeURIComponent(`${runId}:${lastId}`)}`);
    source = feed;
    feed.addEventListener("open", () => {
      retryDelay = 0;
      setStatus("live");
    });
    feed.addEventListener("debug", (e) => {
      useRun(e.lastEventId.slice(0, e.lastEventId.lastIndexOf(":")));
      add(JSON.parse(e.data));
    });
    feed.addEventListener("snapshot", (e) => showSnapshot(JSON.parse(e.data)));
    feed.addEventListener("error", async () => {
      if (feed !== source) return;
      // The browser reconnects by itself unless the server refused.
      if (feed.readyState !== EventSource.CLOSED) return setStatus("connecting", "Reconnecting");
      setStatus("offline");
      // Says why: shows the sign-in form when the session has ended, and the
      // open feeds when the limit is reached.
      const snapshot = await api("/api/snapshot").catch(() => null);
      if (!signedIn || feed !== source) return;
      if (snapshot) {
        showSnapshot(snapshot);
        if (snapshot.live_feeds >= snapshot.max_live_feeds) setStatus("offline", "Feed busy (limit reached)");
      }
      retryDelay = Math.min(Math.max(retryDelay * 2, RETRY_MS[0]), RETRY_MS[1]);
      setTimeout(() => {
        if (signedIn && feed === source) connect();
      }, retryDelay);
    });
  };

  // --- Test events ---------------------------------------------------------

  const showMode = () => {
    const pusher = $("mode").value === "pusher";
    $("event-field").hidden = !pusher;
    $("event").required = pusher;
    $("target-label").textContent = pusher ? "Channel" : "Stream";
  };
  $("mode").addEventListener("change", showMode);
  $("composer").addEventListener("submit", async (e) => {
    e.preventDefault();
    const note = $("composer-note");
    const say = (text, failed) => {
      note.textContent = text;
      note.className = failed ? "error" : "muted";
    };
    let data;
    try {
      data = JSON.parse($("data").value);
    } catch (error) {
      return say(`The data is not JSON: ${error.message}`, true);
    }
    const target = $("target").value;
    try {
      await post("/api/publish", $("mode").value === "pusher"
        ? { mode: "pusher", channel: target, event: $("event").value, data }
        : { mode: "stream", stream: target, data });
      say(`Sent to ${target}`);
    } catch (error) {
      say(error.message, true);
    }
  });

  // --- Start ---------------------------------------------------------------

  const start = async () => {
    const snapshot = await api("/api/snapshot");
    reset();
    showSnapshot(snapshot);
    signedIn = true;
    $("gate").hidden = true;
    $("console").hidden = false;
    const recent = await api(`/api/events?limit=${MAX_ROWS}`);
    useRun(recent.run_id);
    recent.events.forEach(add);
    connect();
    loadStreams();
    clearInterval(streamsTimer);
    streamsTimer = setInterval(loadStreams, 3000);
  };

  start().catch(() => showGate());
})();
