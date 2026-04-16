const http = require("http");
const path = require("path");
const express = require("express");
const helmet = require("helmet");
const { Server } = require("socket.io");

function timingSafeEq(a, b) {
  const sa = String(a ?? "");
  const sb = String(b ?? "");
  if (sa.length !== sb.length) return false;
  let out = 0;
  for (let i = 0; i < sa.length; i++) out |= sa.charCodeAt(i) ^ sb.charCodeAt(i);
  return out === 0;
}

function createServer({ bindHost, port, logger, apiKey }) {
  const app = express();
  app.disable("x-powered-by");
  app.use(
    helmet({
      contentSecurityPolicy: false
    })
  );

  app.use(express.json({ limit: "256kb" }));
  app.use(express.static(path.join(__dirname, "public"), { maxAge: "1h", etag: true }));

  const server = http.createServer(app);
  const io = new Server(server, {
    cors: { origin: false },
    transports: ["websocket", "polling"]
  });

  const expectedApiKey = String(apiKey || "").trim();
  const authEnabled = expectedApiKey.length > 0;

  const state = {
    status: "idle",
    progressPct: 0,
    speedMBps: 0,
    etaSeconds: null,
    currentFile: "",
    streams: [],
    lastError: null,
    startedAt: null,
    updatedAt: Date.now()
  };

  function broadcastState() {
    state.updatedAt = Date.now();
    io.emit("state", state);
  }

  function requireApiKeyHttp(req, res, next) {
    if (!authEnabled) return next();
    const k = req.get("x-api-key") || "";
    if (timingSafeEq(k, expectedApiKey)) return next();
    return res.status(401).json({ ok: false, error: "unauthorized" });
  }

  io.use((socket, next) => {
    if (!authEnabled) return next();
    const k = socket?.handshake?.auth?.apiKey || socket?.handshake?.headers?.["x-api-key"] || "";
    if (timingSafeEq(k, expectedApiKey)) return next();
    const err = new Error("unauthorized");
    err.data = { code: "unauthorized" };
    return next(err);
  });

  io.on("connection", (socket) => {
    socket.emit("state", state);
  });

  const controlHandlers = {
    start: null,
    pause: null,
    resume: null,
    stop: null
  };

  const configHandlers = {
    get: null,
    set: null
  };

  app.get("/api/health", (_req, res) => res.json({ ok: true, status: state.status }));

  app.post("/api/control/:action", requireApiKeyHttp, async (req, res) => {
    const action = req.params.action;
    const handler = controlHandlers[action];
    if (!handler) return res.status(404).json({ ok: false, error: "unknown_action" });
    try {
      await handler(req.body || {});
      return res.json({ ok: true });
    } catch (err) {
      logger?.error({ err }, "control action failed");
      return res.status(500).json({ ok: false, error: String(err?.message || err) });
    }
  });

  app.get("/api/config", requireApiKeyHttp, async (_req, res) => {
    if (!configHandlers.get) return res.status(404).json({ ok: false, error: "config_not_available" });
    try {
      const cfg = await configHandlers.get();
      return res.json({ ok: true, config: cfg });
    } catch (err) {
      logger?.error({ err }, "config get failed");
      return res.status(500).json({ ok: false, error: String(err?.message || err) });
    }
  });

  app.post("/api/config", requireApiKeyHttp, async (req, res) => {
    if (!configHandlers.set) return res.status(404).json({ ok: false, error: "config_not_available" });
    try {
      const next = req.body || {};
      const out = await configHandlers.set(next);
      return res.json({ ok: true, config: out || null });
    } catch (err) {
      const msg = String(err?.message || err);
      const status = err?.code === "invalid_config" ? 400 : err?.code === "busy" ? 409 : 500;
      if (status >= 500) logger?.error({ err }, "config set failed");
      return res.status(status).json({ ok: false, error: msg });
    }
  });

  async function listenWithFallback({ maxTries = 10 } = {}) {
    let attempt = 0;
    let p = port;
    while (attempt < maxTries) {
      try {
        await new Promise((resolve, reject) => {
          const onError = (e) => {
            server.off("listening", onListening);
            reject(e);
          };
          const onListening = () => {
            server.off("error", onError);
            resolve();
          };
          server.once("error", onError);
          server.once("listening", onListening);
          server.listen(p, bindHost);
        });
        return { port: p };
      } catch (e) {
        if (e && e.code === "EADDRINUSE") {
          logger?.warn({ port: p }, "port in use, trying next");
          p += 1;
          attempt += 1;
          continue;
        }
        throw e;
      }
    }
    const err = new Error("No free port found");
    err.code = "EADDRINUSE";
    throw err;
  }

  function attachSyncManager(syncManager) {
    controlHandlers.start = async (opts) => syncManager.start(opts);
    controlHandlers.pause = async () => syncManager.pause();
    controlHandlers.resume = async () => syncManager.resume();
    controlHandlers.stop = async () => syncManager.stop();

    syncManager.on("state", (next) => {
      state.status = next.status;
      state.progressPct = next.progressPct;
      state.speedMBps = next.speedMBps;
      state.etaSeconds = next.etaSeconds;
      state.currentFile = next.currentFile;
      state.streams = next.streams;
      state.lastError = next.lastError;
      state.startedAt = next.startedAt;
      broadcastState();
    });

    syncManager.on("log", (line) => io.emit("log", line));
  }

  function attachConfigHandlers(handlers) {
    configHandlers.get = handlers?.get || null;
    configHandlers.set = handlers?.set || null;
  }

  return {
    app,
    io,
    server,
    state,
    listenWithFallback,
    attachSyncManager,
    attachConfigHandlers
  };
}

module.exports = { createServer };

