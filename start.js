require("dotenv").config();

const fs = require("fs");
const path = require("path");
const readline = require("readline");
const { spawn } = require("child_process");
const pino = require("pino");
const pretty = require("pino-pretty");
const chalkImport = require("chalk");
const chalk = chalkImport?.default ?? chalkImport;
const cliProgress = require("cli-progress");

const { createServer } = require("./server");
const { SyncManager, loadConfigFromEnv } = require("./sync");

const logger = pino(
  { level: process.env.LOG_LEVEL || "info" },
  pretty({ colorize: true, translateTime: "SYS:standard", ignore: "pid,hostname" })
);

function installProcessGuards({ shutdown }) {
  process.on("uncaughtException", (err) => {
    logger.fatal({ err }, "uncaughtException");
  });
  process.on("unhandledRejection", (err) => {
    logger.fatal({ err }, "unhandledRejection");
  });
  process.on("SIGINT", () => shutdown("SIGINT"));
  process.on("SIGTERM", () => shutdown("SIGTERM"));
}

function makeTerminalUI(syncManager) {
  const multibar = new cliProgress.MultiBar(
    {
      clearOnComplete: false,
      hideCursor: true,
      fps: 8,
      format: `{bar} {percentage}% | {speed} MB/s | ETA {etaS} | {file}`
    },
    cliProgress.Presets.shades_grey
  );

  let totalBar = multibar.create(100, 0, { speed: "0.00", etaS: "—", file: "" });
  const streamBars = new Map(); // id -> bar (only for currently running streams)

  let lastRenderTs = 0;
  syncManager.on("state", (st) => {
    const now = Date.now();
    // Throttle terminal repaint
    if (now - lastRenderTs < 120) return;
    lastRenderTs = now;

    const pct = Number.isFinite(st.progressPct) ? st.progressPct : 0;
    const sp = Number.isFinite(st.speedMBps) ? st.speedMBps : 0;
    const etaS = Number.isFinite(st.etaSeconds) ? `${st.etaSeconds}s` : "—";
    const file = st.currentFile ? String(st.currentFile).slice(0, 80) : "";

    totalBar.update(Math.max(0, Math.min(100, pct)), {
      speed: sp.toFixed(2),
      etaS,
      file
    });

    const runningStreams = (st.streams || []).filter((s) => s && s.isRunning);
    const runningIds = new Set(runningStreams.map((s) => s.id));

    // Remove bars for streams that are no longer running (keeps terminal readable when many tasks exist).
    for (const [id, bar] of streamBars.entries()) {
      if (!runningIds.has(id)) {
        try {
          bar.stop();
        } catch (_e) {}
        streamBars.delete(id);
      }
    }

    for (const s of runningStreams) {
      if (!streamBars.has(s.id)) {
        streamBars.set(s.id, multibar.create(100, 0, { speed: "0.00", etaS: "—", file: chalk.gray(s.id) }));
      }
      const bar = streamBars.get(s.id);
      const spS = Number.isFinite(s.speedMBps) ? s.speedMBps : 0;
      const etaStream = Number.isFinite(s.etaSeconds) ? `${s.etaSeconds}s` : "—";
      const fileS = s.currentFile ? String(s.currentFile).slice(0, 60) : chalk.gray(s.id);
      bar.update(Math.max(0, Math.min(100, s.percent || 0)), {
        speed: spS.toFixed(2),
        etaS: etaStream,
        file: fileS
      });
    }

    if (st.status === "done" || st.status === "error" || st.status === "stopped") {
      setTimeout(() => multibar.stop(), 250);
    }
  });
}

function ensureWritableDir(target, logger) {
  try {
    fs.mkdirSync(target, { recursive: true });
    fs.accessSync(target, fs.constants.W_OK);
    return target;
  } catch (e) {
    const fallback = path.join(process.cwd(), "downloads");
    logger.warn({ target, fallback, err: String(e?.message || e) }, "LOCAL_BASE not writable; falling back");
    fs.mkdirSync(fallback, { recursive: true });
    return fallback;
  }
}

function parseEnvFileToMap(raw) {
  const out = new Map();
  const lines = String(raw || "").split(/\r?\n/);
  for (const line of lines) {
    const s = line.trim();
    if (!s || s.startsWith("#")) continue;
    const idx = s.indexOf("=");
    if (idx <= 0) continue;
    const k = s.slice(0, idx).trim();
    const v = s.slice(idx + 1).trim();
    out.set(k, v);
  }
  return out;
}

function serializeEnvMap(map, templateRaw) {
  // Preserve template comments/order when possible.
  const templateLines = String(templateRaw || "").split(/\r?\n/);
  const used = new Set();
  const outLines = [];

  for (const line of templateLines) {
    const m = line.match(/^\s*([A-Z0-9_]+)\s*=/);
    if (!m) {
      outLines.push(line);
      continue;
    }
    const key = m[1];
    if (map.has(key)) {
      outLines.push(`${key}=${map.get(key)}`);
      used.add(key);
    } else {
      outLines.push(line);
    }
  }

  for (const [k, v] of map.entries()) {
    if (used.has(k)) continue;
    outLines.push(`${k}=${v}`);
  }

  // Trim trailing empty lines
  while (outLines.length && outLines[outLines.length - 1].trim() === "") outLines.pop();
  outLines.push("");
  return outLines.join("\n");
}

function readEnvTemplate() {
  const envPath = path.join(__dirname, ".env");
  const examplePath = path.join(__dirname, ".env.example");
  let existingRaw = "";
  try {
    existingRaw = fs.readFileSync(envPath, "utf8");
  } catch (_e) {}
  let templateRaw = "";
  try {
    templateRaw = fs.readFileSync(examplePath, "utf8");
  } catch (_e) {}
  return { envPath, existingRaw, templateRaw };
}

function persistEnvKeys(patch) {
  const { envPath, existingRaw, templateRaw } = readEnvTemplate();
  const map = parseEnvFileToMap(existingRaw);
  for (const [k, v] of Object.entries(patch || {})) {
    if (v == null) continue;
    map.set(String(k), String(v));
  }
  const nextRaw = serializeEnvMap(map, templateRaw || existingRaw);
  fs.writeFileSync(envPath, nextRaw, "utf8");
  require("dotenv").config({ path: envPath, override: true });
}

async function prompt(question, { defaultValue = "" } = {}) {
  if (!process.stdin.isTTY) {
    const err = new Error("Non-interactive shell: cannot run setup prompts. Please create .env from .env.example.");
    err.code = "NON_INTERACTIVE";
    throw err;
  }
  const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
  const q = defaultValue ? `${question} (${defaultValue}): ` : `${question}: `;
  const answer = await new Promise((resolve) => rl.question(q, resolve));
  rl.close();
  const v = String(answer || "").trim();
  return v.length ? v : String(defaultValue || "").trim();
}

async function ensureEnvConfigured(logger) {
  const { existingRaw, templateRaw } = readEnvTemplate();

  const map = parseEnvFileToMap(existingRaw);
  const templateMap = parseEnvFileToMap(templateRaw);

  const get = (k) => {
    const v = String(map.get(k) ?? process.env[k] ?? "").trim();
    return v;
  };

  const needsSetup =
    !get("REMOTE_HOST") ||
    get("REMOTE_HOST") === "your.vps.example.com" ||
    get("REMOTE_HOST") === "your.vps.example.com:22" ||
    !get("REMOTE_USER") ||
    !get("REMOTE_PORT") ||
    !get("REMOTE_BASE") ||
    !get("LOCAL_BASE");

  if (!needsSetup) return false;

  // Default: do NOT block startup with terminal prompts.
  // If you want the old behavior, set CLI_SETUP=true.
  const cliSetup = String(process.env.CLI_SETUP || "false").toLowerCase() === "true";
  if (!cliSetup) {
    // Ensure .env exists (best-effort), but let the Web Settings page handle actual values.
    if (!existingRaw.trim() && templateRaw.trim()) {
      try {
        fs.writeFileSync(path.join(__dirname, ".env"), templateRaw, "utf8");
        require("dotenv").config({ path: path.join(__dirname, ".env"), override: true });
        logger.info(chalk.green("Created .env from .env.example. Configure it via /settings.html"));
      } catch (e) {
        logger.warn({ err: String(e?.message || e) }, "Failed to create .env from template");
      }
    } else {
      logger.warn(chalk.yellow("Config incomplete. Open /settings.html to fill settings (no terminal prompts)."));
    }
    return true;
  }

  logger.info(chalk.cyan("First run setup: please enter your installation settings."));

  const remoteHost = await prompt("REMOTE_HOST", { defaultValue: get("REMOTE_HOST") || templateMap.get("REMOTE_HOST") || "" });
  const remotePort = await prompt("REMOTE_PORT", { defaultValue: get("REMOTE_PORT") || templateMap.get("REMOTE_PORT") || "22" });
  const remoteUser = await prompt("REMOTE_USER", { defaultValue: get("REMOTE_USER") || templateMap.get("REMOTE_USER") || "root" });
  const sshKeyPath = await prompt("SSH_KEY_PATH", { defaultValue: get("SSH_KEY_PATH") || templateMap.get("SSH_KEY_PATH") || "" });
  const remoteBase = await prompt("REMOTE_BASE", { defaultValue: get("REMOTE_BASE") || templateMap.get("REMOTE_BASE") || "/home" });
  const localBase = await prompt("LOCAL_BASE", {
    defaultValue: get("LOCAL_BASE") || templateMap.get("LOCAL_BASE") || path.join(process.cwd(), "downloads")
  });

  map.set("REMOTE_HOST", remoteHost);
  map.set("REMOTE_PORT", remotePort);
  map.set("REMOTE_USER", remoteUser);
  map.set("SSH_KEY_PATH", sshKeyPath);
  map.set("REMOTE_BASE", remoteBase);
  map.set("LOCAL_BASE", localBase);

  persistEnvKeys({
    REMOTE_HOST: remoteHost,
    REMOTE_PORT: remotePort,
    REMOTE_USER: remoteUser,
    SSH_KEY_PATH: sshKeyPath,
    REMOTE_BASE: remoteBase,
    LOCAL_BASE: localBase
  });
  logger.info(chalk.green("Saved settings to .env"));
  return true;
}

function shouldAutoOpenDashboard() {
  return String(process.env.AUTO_OPEN_DASHBOARD ?? "true").toLowerCase() === "true";
}

function shouldAutoStartSync() {
  // Default to false so user can edit Settings first.
  return String(process.env.AUTO_START ?? "false").toLowerCase() === "true";
}

function openDashboard(url, logger) {
  if (!process.stdout.isTTY) return;
  try {
    const proc = spawn("sh", ["-lc", `command -v xdg-open >/dev/null 2>&1 && xdg-open "${url}" >/dev/null 2>&1`], {
      stdio: "ignore",
      detached: true
    });
    proc.unref();
  } catch (e) {
    logger?.warn?.({ err: String(e?.message || e) }, "auto-open dashboard failed");
  }
}

async function main() {
  const didSetup = (await ensureEnvConfigured(logger)) === true;
  const cfg = loadConfigFromEnv(process.env);
  if (!cfg.remoteHost || cfg.remoteHost === "your.vps.example.com" || cfg.remoteHost === "your.vps.example.com:22") {
    logger.warn("REMOTE_HOST is not set (or still example). Configure it in /settings.html before starting sync.");
  }

  logger.info(
    {
      remote: `${cfg.remoteUser}@${cfg.remoteHost || "?"}:${cfg.remotePort}`,
      remoteBase: cfg.remoteBase,
      localBase: cfg.localBase,
      parallelism: cfg.parallelism,
      discoverRemoteHome: cfg.discoverRemoteHome
    },
    "config"
  );

  cfg.localBase = ensureWritableDir(cfg.localBase, logger);

  const syncManager = new SyncManager(cfg);
  makeTerminalUI(syncManager);

  syncManager.on("log", (l) => {
    const level = l.level || "info";
    const msg = l.streamId ? `[${l.streamId}] ${l.msg}` : l.msg;
    logger[level] ? logger[level](msg) : logger.info(msg);
  });

  const srv = createServer({ bindHost: cfg.bindHost, port: cfg.port, logger, apiKey: cfg.apiKey });
  srv.attachSyncManager(syncManager);
  srv.attachConfigHandlers({
    get: async () => {
      return {
        REMOTE_HOST: String(syncManager.config.remoteHost || process.env.REMOTE_HOST || cfg.remoteHost || ""),
        REMOTE_PORT: String(syncManager.config.remotePort || process.env.REMOTE_PORT || cfg.remotePort || 22),
        REMOTE_USER: String(syncManager.config.remoteUser || process.env.REMOTE_USER || cfg.remoteUser || "root"),
        SSH_KEY_PATH: String(syncManager.config.sshKeyPath || process.env.SSH_KEY_PATH || cfg.sshKeyPath || ""),
        REMOTE_BASE: String(syncManager.config.remoteBase || process.env.REMOTE_BASE || cfg.remoteBase || "/home"),
        LOCAL_BASE: String(syncManager.config.localBase || process.env.LOCAL_BASE || cfg.localBase || ""),
        PARALLELISM: String(syncManager.config.parallelism || process.env.PARALLELISM || cfg.parallelism || 4),
        DISCOVER_REMOTE_HOME: String(syncManager.config.discoverRemoteHome ? "true" : "false"),
        RSYNC_COMPRESS: String(syncManager.config.rsyncCompress ? "true" : "false"),
        RSYNC_WHOLE_FILE: String(syncManager.config.rsyncWholeFile ? "true" : "false"),
        RSYNC_ACL: String(syncManager.config.rsyncAcls ? "true" : "false"),
        RSYNC_XATTR: String(syncManager.config.rsyncXattrs ? "true" : "false"),
        RSYNC_HARDLINKS: String(syncManager.config.rsyncHardlinks ? "true" : "false"),
        RSYNC_INPLACE: String(syncManager.config.rsyncInplace ? "true" : "false"),
        SSH_COMPRESSION: String(syncManager.config.sshCompression ? "true" : "false"),
        SPEED_EWMA_ALPHA: String(syncManager.config.speedEwmaAlpha || process.env.SPEED_EWMA_ALPHA || cfg.speedEwmaAlpha || 0.2)
      };
    },
    set: async (next) => {
      const busy = new Set(["running", "retrying", "paused", "stopping"]);
      if (busy.has(String(syncManager.status || ""))) {
        const err = new Error("Sync is busy; stop it before changing config.");
        err.code = "busy";
        throw err;
      }

      const pick = (k, fallback = "") => {
        const v = String(next?.[k] ?? "").trim();
        return v.length ? v : fallback;
      };

      const remoteHost = pick("REMOTE_HOST");
      const remotePortRaw = pick("REMOTE_PORT", "22");
      const remoteUser = pick("REMOTE_USER", "root");
      const sshKeyPath = pick("SSH_KEY_PATH");
      const remoteBase = pick("REMOTE_BASE", "/home");
      const localBaseRaw = pick("LOCAL_BASE", path.join(process.cwd(), "downloads"));
      const parallelismRaw = pick("PARALLELISM", "4");
      const discoverRemoteHome = String(next?.DISCOVER_REMOTE_HOME ?? "true").toLowerCase() === "true";
      const rsyncCompress = String(next?.RSYNC_COMPRESS ?? "false").toLowerCase() === "true";
      const rsyncWholeFile = String(next?.RSYNC_WHOLE_FILE ?? "false").toLowerCase() === "true";
      const rsyncAcls = String(next?.RSYNC_ACL ?? "true").toLowerCase() === "true";
      const rsyncXattrs = String(next?.RSYNC_XATTR ?? "true").toLowerCase() === "true";
      const rsyncHardlinks = String(next?.RSYNC_HARDLINKS ?? "true").toLowerCase() === "true";
      const rsyncInplace = String(next?.RSYNC_INPLACE ?? "true").toLowerCase() === "true";
      const sshCompression = String(next?.SSH_COMPRESSION ?? "false").toLowerCase() === "true";
      const speedEwmaAlphaRaw = pick("SPEED_EWMA_ALPHA", "0.2");

      const remotePort = Number(remotePortRaw);
      const parallelism = Number(parallelismRaw);
      const speedEwmaAlpha = Number(speedEwmaAlphaRaw);
      if (!remoteHost) {
        const err = new Error("REMOTE_HOST is required");
        err.code = "invalid_config";
        throw err;
      }
      if (!Number.isFinite(remotePort) || remotePort <= 0 || remotePort > 65535) {
        const err = new Error("REMOTE_PORT must be 1..65535");
        err.code = "invalid_config";
        throw err;
      }
      if (!remoteUser) {
        const err = new Error("REMOTE_USER is required");
        err.code = "invalid_config";
        throw err;
      }
      if (!remoteBase.startsWith("/")) {
        const err = new Error("REMOTE_BASE must be an absolute path (start with /)");
        err.code = "invalid_config";
        throw err;
      }
      if (!localBaseRaw) {
        const err = new Error("LOCAL_BASE is required");
        err.code = "invalid_config";
        throw err;
      }
      if (!Number.isFinite(parallelism) || parallelism < 1 || parallelism > 16) {
        const err = new Error("PARALLELISM must be 1..16");
        err.code = "invalid_config";
        throw err;
      }
      if (!Number.isFinite(speedEwmaAlpha) || speedEwmaAlpha <= 0 || speedEwmaAlpha > 1) {
        const err = new Error("SPEED_EWMA_ALPHA must be >0 and <=1");
        err.code = "invalid_config";
        throw err;
      }

      const localBase = ensureWritableDir(localBaseRaw, logger);

      persistEnvKeys({
        REMOTE_HOST: remoteHost,
        REMOTE_PORT: String(remotePort),
        REMOTE_USER: remoteUser,
        SSH_KEY_PATH: sshKeyPath,
        REMOTE_BASE: remoteBase,
        LOCAL_BASE: localBase,
        PARALLELISM: String(Math.round(parallelism)),
        DISCOVER_REMOTE_HOME: discoverRemoteHome ? "true" : "false",
        RSYNC_COMPRESS: rsyncCompress ? "true" : "false",
        RSYNC_WHOLE_FILE: rsyncWholeFile ? "true" : "false",
        RSYNC_ACL: rsyncAcls ? "true" : "false",
        RSYNC_XATTR: rsyncXattrs ? "true" : "false",
        RSYNC_HARDLINKS: rsyncHardlinks ? "true" : "false",
        RSYNC_INPLACE: rsyncInplace ? "true" : "false",
        SSH_COMPRESSION: sshCompression ? "true" : "false",
        SPEED_EWMA_ALPHA: String(speedEwmaAlpha)
      });

      // Apply immediately for next start() without requiring restart
      syncManager.config.remoteHost = remoteHost;
      syncManager.config.remotePort = remotePort;
      syncManager.config.remoteUser = remoteUser;
      syncManager.config.sshKeyPath = sshKeyPath;
      syncManager.config.remoteBase = remoteBase;
      syncManager.config.localBase = localBase;
      syncManager.config.parallelism = Math.round(parallelism);
      syncManager.config.discoverRemoteHome = discoverRemoteHome;
      syncManager.config.rsyncCompress = rsyncCompress;
      syncManager.config.rsyncWholeFile = rsyncWholeFile;
      syncManager.config.rsyncAcls = rsyncAcls;
      syncManager.config.rsyncXattrs = rsyncXattrs;
      syncManager.config.rsyncHardlinks = rsyncHardlinks;
      syncManager.config.rsyncInplace = rsyncInplace;
      syncManager.config.sshCompression = sshCompression;
      syncManager.config.speedEwmaAlpha = speedEwmaAlpha;

      return {
        REMOTE_HOST: remoteHost,
        REMOTE_PORT: String(remotePort),
        REMOTE_USER: remoteUser,
        SSH_KEY_PATH: sshKeyPath,
        REMOTE_BASE: remoteBase,
        LOCAL_BASE: localBase,
        PARALLELISM: String(Math.round(parallelism)),
        DISCOVER_REMOTE_HOME: discoverRemoteHome ? "true" : "false",
        RSYNC_COMPRESS: rsyncCompress ? "true" : "false",
        RSYNC_WHOLE_FILE: rsyncWholeFile ? "true" : "false",
        RSYNC_ACL: rsyncAcls ? "true" : "false",
        RSYNC_XATTR: rsyncXattrs ? "true" : "false",
        RSYNC_HARDLINKS: rsyncHardlinks ? "true" : "false",
        RSYNC_INPLACE: rsyncInplace ? "true" : "false",
        SSH_COMPRESSION: sshCompression ? "true" : "false",
        SPEED_EWMA_ALPHA: String(speedEwmaAlpha)
      };
    }
  });
  const { port } = await srv.listenWithFallback({ maxTries: 20 });

  const baseUrl = `http://${cfg.bindHost === "0.0.0.0" ? "127.0.0.1" : cfg.bindHost}:${port}`;
  const settingsUrl = `${baseUrl}/settings.html`;
  const dashboardUrl = `${baseUrl}/index.html`;
  logger.info(`Settings: ${settingsUrl}`);
  logger.info(`Dashboard: ${dashboardUrl}`);

  if (shouldAutoOpenDashboard()) {
    openDashboard(settingsUrl, logger);
  }

  let shuttingDown = false;
  const shutdown = async (reason) => {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.warn({ reason }, "shutting down");
    try {
      syncManager.stop();
    } catch (_e) {}

    // Give rsync processes a moment to terminate gracefully.
    await new Promise((r) => setTimeout(r, 800));

    try {
      srv.io?.close?.();
    } catch (_e) {}
    try {
      await new Promise((resolve) => srv.server.close(resolve));
    } catch (_e) {}
    process.exit(reason === "SIGINT" ? 130 : 143);
  };

  installProcessGuards({ shutdown });

  // Auto-start sync (default: false so you can edit Settings first)
  if (!didSetup && shouldAutoStartSync() && cfg.remoteHost && cfg.remoteHost !== "your.vps.example.com" && cfg.remoteHost !== "your.vps.example.com:22") {
    syncManager.start().catch((err) => logger.error({ err }, "sync start failed"));
  }
}

main().catch((err) => {
  // Last-resort guard
  logger.fatal({ err }, "fatal");
  process.exit(1);
});

