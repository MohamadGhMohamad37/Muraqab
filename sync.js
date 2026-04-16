const { EventEmitter } = require("events");
const { spawn } = require("child_process");
const path = require("path");

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function parseBackoffSchedule(raw) {
  const parts = String(raw || "1,5,10")
    .split(",")
    .map((s) => Number(s.trim()))
    .filter((n) => Number.isFinite(n) && n >= 0);
  return parts.length ? parts : [1, 5, 10];
}

function toSecondsFromRsyncETA(token) {
  // rsync --info=progress2 prints ETA like "0:00:10" or "1:23:45"
  const s = String(token || "").trim();
  if (!s) return null;
  const parts = s.split(":").map((x) => Number(x));
  if (parts.some((n) => !Number.isFinite(n))) return null;
  if (parts.length === 3) return parts[0] * 3600 + parts[1] * 60 + parts[2];
  if (parts.length === 2) return parts[0] * 60 + parts[1];
  return null;
}

function mbpsFromRsyncSpeed(token) {
  // tokens like "12.34MB/s" "123.4kB/s" "1.2GB/s"
  const s = String(token || "").trim();
  const m = s.match(/^([\d.]+)\s*([kMG]?B)\/s$/i);
  if (!m) return null;
  const v = Number(m[1]);
  if (!Number.isFinite(v)) return null;
  const unit = m[2].toUpperCase();
  const mult =
    unit === "KB" ? 1 / 1024 : unit === "MB" ? 1 : unit === "GB" ? 1024 : 1 / (1024 * 1024);
  return v * mult;
}

function safeNumber(n, fallback = 0) {
  return Number.isFinite(n) ? n : fallback;
}

function buildSshArgs({ keyPath, port, connectTimeoutSeconds, controlPersistSeconds, compression }) {
  const args = [];
  // Ignore system ssh_config (can be broken/mis-permissioned on some systems)
  args.push("-F", "/dev/null");
  args.push("-p", String(port || 22));
  args.push("-o", "BatchMode=yes");
  args.push("-o", `ConnectTimeout=${String(connectTimeoutSeconds || 10)}`);
  args.push("-o", "ServerAliveInterval=10");
  args.push("-o", "ServerAliveCountMax=3");
  if (compression) args.push("-o", "Compression=yes");
  // Reuse connections to avoid kex/connection reset storms
  args.push("-o", "ControlMaster=auto");
  args.push("-o", `ControlPersist=${String(controlPersistSeconds || 90)}s`);
  args.push("-o", "ControlPath=/tmp/rsync-%C");
  if (keyPath) args.push("-i", keyPath);
  return args;
}

function buildRsyncArgs({ excludes, bwLimitKbps, compress, wholeFile, acls, xattrs, hardlinks, inplace }) {
  const args = [];
  args.push("-a");
  if (hardlinks) args.push("-H");
  if (acls) args.push("-A");
  if (xattrs) args.push("-X");
  if (compress) args.push("-z");
  if (wholeFile) args.push("--whole-file");
  args.push("--numeric-ids");
  args.push("--partial");
  if (inplace) args.push("--inplace");
  args.push("--human-readable");
  args.push("--info=progress2,name");
  args.push("--outbuf=L");
  args.push("--delete-delay");
  args.push("--timeout=60");
  if (bwLimitKbps && Number(bwLimitKbps) > 0) args.push(`--bwlimit=${String(bwLimitKbps)}`);
  for (const ex of excludes || []) args.push(`--exclude=${ex}`);
  return args;
}

function spawnMaybeSshpass({ sshPassword }, cmd, args, opts) {
  if (!sshPassword) return spawn(cmd, args, opts);
  // optional password fallback (requires sshpass installed)
  const spArgs = ["-p", sshPassword, cmd, ...args];
  return spawn("sshpass", spArgs, opts);
}

async function commandExists(cmd) {
  const proc = spawn("sh", ["-lc", `command -v ${cmd} >/dev/null 2>&1`], { stdio: "ignore" });
  const code = await new Promise((r) => proc.on("close", r));
  return code === 0;
}

function parseProgress2Line(line) {
  // Typical: "  1,234,567  12%   1.23MB/s    0:00:10 (xfr#1, to-chk=3/10)"
  // We avoid heavy regex: scan tokens.
  const s = line.trim();
  if (!s) return null;
  const tokens = s.split(/\s+/);
  if (tokens.length < 4) return null;
  const pctTok = tokens.find((t) => t.endsWith("%"));
  if (!pctTok) return null;
  const pct = Number(pctTok.slice(0, -1));
  if (!Number.isFinite(pct)) return null;

  // bytes is usually first token (may contain commas)
  const bytesTok = tokens[0].replaceAll(",", "");
  const bytes = Number(bytesTok);
  const speedTok = tokens.find((t) => /B\/s$/i.test(t));
  const etaTok = tokens.find((t) => /^\d+:\d{2}(:\d{2})?$/.test(t));
  return {
    transferredBytes: Number.isFinite(bytes) ? bytes : null,
    percent: pct,
    speedMBps: mbpsFromRsyncSpeed(speedTok),
    etaSeconds: toSecondsFromRsyncETA(etaTok),
    raw: s
  };
}

class RsyncStream extends EventEmitter {
  constructor({ id, remoteSpec, remotePath, localPath, ssh, rsync, sshPassword, logger, idleTimeoutSeconds }) {
    super();
    this.id = id;
    this.remoteSpec = remoteSpec;
    this.remotePath = remotePath;
    this.localPath = localPath;
    this.ssh = ssh;
    this.rsync = rsync;
    this.sshPassword = sshPassword;
    this.logger = logger;
    this.idleTimeoutSeconds = Number(idleTimeoutSeconds || 0) || 0;

    this.proc = null;
    this.paused = false;
    this._idleTimer = null;
    this._lastOutputAt = 0;
    this._watchdogStopRequested = false;
    this._stderrTail = [];
    this._stdoutTail = [];
    this._tailLimit = 25;

    this.lastProgress = {
      percent: 0,
      transferredBytes: 0,
      inferredTotalBytes: null,
      speedMBps: 0,
      etaSeconds: null,
      currentFile: ""
    };
  }

  start() {
    if (this.proc) return;
    this._watchdogStopRequested = false;
    this.isRunning = true;
    const remoteSrc = `${this.remoteSpec}:${this.remotePath.replace(/\/+$/, "")}/`;
    const localDst = path.resolve(this.localPath) + "/";

    const sshCmd = ["ssh", ...this.ssh.args].join(" ");
    const args = [...this.rsync.args, "-e", sshCmd, remoteSrc, localDst];

    const env = { ...process.env };
    // prevent rsync from producing locale-dependent numbers
    env.LC_ALL = "C";

    const proc = spawnMaybeSshpass({ sshPassword: this.sshPassword }, this.rsync.bin, args, {
      stdio: ["ignore", "pipe", "pipe"],
      env
    });

    this.proc = proc;
    this._lastOutputAt = Date.now();
    this.emit("log", { level: "info", streamId: this.id, msg: `rsync started: ${this.remotePath}` });

    let stdoutBuf = "";
    let stderrBuf = "";

    const onLine = (line) => {
      const p = parseProgress2Line(line);
      if (p) {
        const pct = Math.max(0, Math.min(100, p.percent));
        const transferred = p.transferredBytes ?? this.lastProgress.transferredBytes;
        let inferredTotal = null;
        if (pct > 0 && Number.isFinite(transferred) && transferred > 0) {
          inferredTotal = Math.round(transferred / (pct / 100));
          if (!Number.isFinite(inferredTotal) || inferredTotal <= 0) inferredTotal = null;
        }

        this.lastProgress.percent = pct;
        this.lastProgress.transferredBytes = safeNumber(transferred, this.lastProgress.transferredBytes);
        this.lastProgress.inferredTotalBytes = inferredTotal;
        this.lastProgress.speedMBps = safeNumber(p.speedMBps, this.lastProgress.speedMBps);
        this.lastProgress.etaSeconds = p.etaSeconds ?? this.lastProgress.etaSeconds;
        this.emit("progress", { ...this.lastProgress });
        return;
      }

      // Non-progress lines are usually filenames or warnings; treat as current file.
      // Avoid noisy spam: ignore common rsync meta lines.
      const l = line.trim();
      if (!l) return;
      if (l.startsWith("sending incremental file list")) return;
      if (l.startsWith("sent ")) return;
      if (l.startsWith("total size is ")) return;
      if (l.startsWith("created directory")) return;
      if (l.includes("(xfr#") && l.includes("to-chk=")) return;

      this.lastProgress.currentFile = l;
      this.emit("progress", { ...this.lastProgress });
    };

    const pushTail = (arr, line) => {
      const s = String(line || "").trimEnd();
      if (!s) return;
      arr.push(s);
      if (arr.length > this._tailLimit) arr.splice(0, arr.length - this._tailLimit);
    };

    const flushLines = (data, isErr) => {
      const str = data.toString("utf8");
      this._lastOutputAt = Date.now();
      if (isErr) stderrBuf += str;
      else stdoutBuf += str;

      const buf = isErr ? stderrBuf : stdoutBuf;
      const parts = buf.split("\n");
      const keep = parts.pop() ?? "";
      for (const line of parts) {
        if (isErr) pushTail(this._stderrTail, line);
        else pushTail(this._stdoutTail, line);
        onLine(line);
      }
      if (isErr) stderrBuf = keep;
      else stdoutBuf = keep;
    };

    proc.stdout.on("data", (d) => flushLines(d, false));
    proc.stderr.on("data", (d) => flushLines(d, true));

    // Watchdog: if rsync stops emitting output for too long, it is likely hung.
    // Note: rsync's --timeout only covers socket I/O; it may not trip on some hangs.
    if (this.idleTimeoutSeconds > 0) {
      if (this._idleTimer) clearInterval(this._idleTimer);
      this._idleTimer = setInterval(() => {
        if (!this.proc || this._watchdogStopRequested) return;
        const idleForMs = Date.now() - (this._lastOutputAt || Date.now());
        if (idleForMs < this.idleTimeoutSeconds * 1000) return;
        this._watchdogStopRequested = true;
        this.emit("log", {
          level: "warn",
          streamId: this.id,
          msg: `rsync idle for ${Math.round(idleForMs / 1000)}s; terminating to unblock`
        });
        try {
          this.proc.kill("SIGTERM");
        } catch (_e) {}
        setTimeout(() => {
          if (!this.proc) return;
          try {
            this.proc.kill("SIGKILL");
          } catch (_e) {}
        }, 5000);
      }, 1000);
      // Avoid keeping the process alive only for the watchdog interval
      this._idleTimer.unref?.();
    }

    proc.on("error", (err) => {
      this.emit("log", { level: "error", streamId: this.id, msg: `rsync spawn error: ${String(err?.message || err)}` });
      this.emit("exit", { code: 255, signal: null, error: err });
    });

    proc.on("close", (code, signal) => {
      this.proc = null;
      this.isRunning = false;
      if (this._idleTimer) {
        clearInterval(this._idleTimer);
        this._idleTimer = null;
      }
      this.emit("exit", { code, signal, error: null, stderrTail: this._stderrTail.slice(-this._tailLimit) });
    });
  }

  pause() {
    if (!this.proc || this.paused) return;
    try {
      this.proc.kill("SIGSTOP");
      this.paused = true;
      this.emit("log", { level: "info", streamId: this.id, msg: "paused" });
    } catch (_e) {}
  }

  resume() {
    if (!this.proc || !this.paused) return;
    try {
      this.proc.kill("SIGCONT");
      this.paused = false;
      this.emit("log", { level: "info", streamId: this.id, msg: "resumed" });
    } catch (_e) {}
  }

  stop() {
    if (!this.proc) return;
    this._watchdogStopRequested = true;
    try {
      this.proc.kill("SIGTERM");
    } catch (_e) {}
  }
}

class SyncManager extends EventEmitter {
  constructor(config) {
    super();
    this.config = config;
    this.streams = [];
    this.status = "idle";
    this.startedAt = null;
    this.lastError = null;
    this._stopRequested = false;
    this._paused = false;

    this._aggregate = {
      progressPct: 0,
      speedMBps: 0,
      speedAvgMBps: 0,
      speedPeakMBps: 0,
      etaSeconds: null,
      transferredBytes: 0,
      totalBytes: null,
      currentFile: "",
      streams: []
    };

    this._rateState = {
      lastBytes: 0,
      lastTs: 0,
      ewmaMBps: 0,
      peakMBps: 0
    };
  }

  _emitState() {
    this.emit("state", {
      status: this.status,
      startedAt: this.startedAt,
      lastError: this.lastError,
      progressPct: safeNumber(this._aggregate.progressPct, 0),
      speedMBps: safeNumber(this._aggregate.speedMBps, 0),
      speedAvgMBps: safeNumber(this._aggregate.speedAvgMBps, 0),
      speedPeakMBps: safeNumber(this._aggregate.speedPeakMBps, 0),
      etaSeconds: this._aggregate.etaSeconds,
      transferredBytes: safeNumber(this._aggregate.transferredBytes, 0),
      totalBytes: this._aggregate.totalBytes,
      currentFile: this._aggregate.currentFile || "",
      streams: this._aggregate.streams
    });
  }

  _emitLog(level, msg, extra = {}) {
    this.emit("log", { ts: Date.now(), level, msg, ...extra });
  }

  async _discoverRemoteHomePaths() {
    const { remoteUser, remoteHost, remotePort, sshKeyPath, sshPassword } = this.config;
    const sshArgs = buildSshArgs({
      keyPath: sshKeyPath,
      port: remotePort,
      connectTimeoutSeconds: this.config.sshConnectTimeoutSeconds,
      controlPersistSeconds: this.config.sshControlPersistSeconds,
      compression: !!this.config.sshCompression
    });

    const remote = `${remoteUser}@${remoteHost}`;
    const base = this.config.remoteBase;

    const cmd = "ssh";
    const args = [...sshArgs, remote, `ls -1 ${base}`];
    const proc = spawnMaybeSshpass({ sshPassword }, cmd, args, { stdio: ["ignore", "pipe", "pipe"], env: { ...process.env, LC_ALL: "C" } });

    const out = await new Promise((resolve, reject) => {
      let o = "";
      let e = "";
      proc.stdout.on("data", (d) => (o += d.toString("utf8")));
      proc.stderr.on("data", (d) => (e += d.toString("utf8")));
      proc.on("error", reject);
      proc.on("close", (code) => {
        if (code === 0) return resolve(o);
        const err = new Error(`ssh discovery failed (code ${code}): ${e.trim() || o.trim()}`);
        err.code = code;
        reject(err);
      });
    });

    const names = out
      .split("\n")
      .map((s) => s.trim())
      .filter(Boolean)
      .filter((s) => !s.startsWith("."));

    return names.map((n) => path.posix.join(base, n));
  }

  _makeStreams(remotePaths) {
    const {
      remoteUser,
      remoteHost,
      remotePort,
      sshKeyPath,
      sshPassword,
      localBase,
      excludes,
      bwLimitKbps,
      rsyncCompress,
      rsyncWholeFile,
      sshCompression,
      rsyncAcls,
      rsyncXattrs,
      rsyncHardlinks,
      rsyncInplace
    } = this.config;

    const sshArgs = buildSshArgs({
      keyPath: sshKeyPath,
      port: remotePort,
      connectTimeoutSeconds: this.config.sshConnectTimeoutSeconds,
      controlPersistSeconds: this.config.sshControlPersistSeconds,
      compression: !!sshCompression
    });
    const rsyncArgs = buildRsyncArgs({
      excludes,
      bwLimitKbps,
      compress: !!rsyncCompress,
      wholeFile: !!rsyncWholeFile,
      acls: !!rsyncAcls,
      xattrs: !!rsyncXattrs,
      hardlinks: rsyncHardlinks !== false,
      inplace: rsyncInplace !== false
    });

    const ssh = { args: sshArgs };
    const rsync = { bin: "rsync", args: rsyncArgs };

    const remoteSpec = `${remoteUser}@${remoteHost}`;

    return remotePaths.map((rp, idx) => {
      const localPath = path.join(localBase, path.basename(rp));
      const stream = new RsyncStream({
        id: `s${idx + 1}`,
        remoteSpec,
        remotePath: rp,
        localPath,
        ssh,
        rsync,
        sshPassword,
        logger: null,
        idleTimeoutSeconds: this.config.rsyncIdleTimeoutSeconds
      });
      return stream;
    });
  }

  _recomputeAggregate() {
    const snaps = this.streams.map((s) => ({ id: s.id, isRunning: !!s.isRunning, ...s.lastProgress }));

    const totals = [];
    const transferred = [];
    let speedSumFromRsync = 0;
    let currentFile = "";

    for (const sn of snaps) {
      if (sn.currentFile) currentFile = sn.currentFile;
      speedSumFromRsync += safeNumber(sn.speedMBps, 0);
      if (Number.isFinite(sn.inferredTotalBytes) && sn.inferredTotalBytes > 0) totals.push(sn.inferredTotalBytes);
      if (Number.isFinite(sn.transferredBytes) && sn.transferredBytes >= 0) transferred.push(sn.transferredBytes);
    }

    let progressPct = 0;
    const sumTransferred = transferred.reduce((a, b) => a + b, 0);
    const sumTotals = totals.reduce((a, b) => a + b, 0);
    if (sumTotals > 0 && sumTransferred >= 0) {
      progressPct = Math.max(0, Math.min(100, (sumTransferred / sumTotals) * 100));
    } else {
      const percents = snaps.map((s) => safeNumber(s.percent, 0));
      progressPct = percents.length ? percents.reduce((a, b) => a + b, 0) / percents.length : 0;
    }

    // Speed + ETA: use bytes delta/time when possible, smooth with EWMA.
    const now = Date.now();
    const prevTs = this._rateState.lastTs || now;
    const prevBytes = this._rateState.lastBytes || 0;
    const dtMs = Math.max(1, now - prevTs);
    const dBytes = Math.max(0, sumTransferred - prevBytes);
    const instMBpsFromBytes = (dBytes / (dtMs / 1000)) / (1024 * 1024);

    // Prefer bytes-based instantaneous speed; fallback to rsync-provided sum if delta is too small.
    const instMBps = instMBpsFromBytes > 0 ? instMBpsFromBytes : safeNumber(speedSumFromRsync, 0);
    const alpha = Math.max(0.05, Math.min(0.5, Number(this.config.speedEwmaAlpha || 0.2) || 0.2));
    const ewma = this._rateState.ewmaMBps ? alpha * instMBps + (1 - alpha) * this._rateState.ewmaMBps : instMBps;
    const peak = Math.max(this._rateState.peakMBps || 0, instMBps);

    this._rateState.lastTs = now;
    this._rateState.lastBytes = sumTransferred;
    this._rateState.ewmaMBps = ewma;
    this._rateState.peakMBps = peak;

    let etaSeconds = null;
    if (sumTotals > 0 && ewma > 0.01) {
      const remainingBytes = Math.max(0, sumTotals - sumTransferred);
      etaSeconds = Math.round(remainingBytes / (ewma * 1024 * 1024));
    }

    this._aggregate = {
      progressPct,
      speedMBps: instMBps,
      speedAvgMBps: ewma,
      speedPeakMBps: peak,
      etaSeconds,
      transferredBytes: sumTransferred,
      totalBytes: sumTotals > 0 ? sumTotals : null,
      currentFile,
      streams: snaps.map((s) => ({
        id: s.id,
        isRunning: !!s.isRunning,
        percent: safeNumber(s.percent, 0),
        speedMBps: safeNumber(s.speedMBps, 0),
        etaSeconds: s.etaSeconds ?? null,
        currentFile: s.currentFile || "",
        transferredBytes: safeNumber(s.transferredBytes, 0),
        inferredTotalBytes: s.inferredTotalBytes ?? null
      }))
    };

    this._emitState();
  }

  async start() {
    if (this.status === "running") return;
    if (this.status === "paused") return this.resume();
    this._stopRequested = false;
    this._paused = false;
    this.lastError = null;
    this.startedAt = Date.now();
    this.status = "running";
    this._emitState();

    const backoff = parseBackoffSchedule(this.config.retryBackoffSchedule);
    const maxAttempts = Number(this.config.retryMaxAttempts || 0); // 0 => infinite

    let attempt = 0;

    while (!this._stopRequested) {
      attempt += 1;
      try {
        if (this.config.sshPassword) {
          const ok = await commandExists("sshpass");
          if (!ok) {
            throw new Error("SSH_PASSWORD is set but 'sshpass' is not installed. Install sshpass or use SSH_KEY_PATH.");
          }
        }
        // Reset rate estimator each new attempt
        this._rateState.lastBytes = 0;
        this._rateState.lastTs = 0;
        this._rateState.ewmaMBps = 0;
        this._rateState.peakMBps = 0;

        const remotePaths = await this._resolveRemotePaths();
        this.streams = this._makeStreams(remotePaths);
        this._wireStreams();
        await this._runOnce();
        if (this._stopRequested) break;
        this.status = "done";
        this._emitState();
        return;
      } catch (err) {
        this.lastError = String(err?.message || err);
        this._emitLog("error", `sync attempt failed: ${this.lastError}`);
        if (this._stopRequested) break;

        if (maxAttempts > 0 && attempt >= maxAttempts) {
          this.status = "error";
          this._emitState();
          return;
        }

        const delayS = backoff[Math.min(backoff.length - 1, attempt - 1)] ?? backoff[backoff.length - 1];
        this.status = "retrying";
        this._emitState();
        await sleep(delayS * 1000);
        this.status = "running";
        this._emitState();
      }
    }

    this.status = "stopped";
    this._emitState();
  }

  async _resolveRemotePaths() {
    if (Array.isArray(this.config.remotePaths) && this.config.remotePaths.length) return this.config.remotePaths;
    if (this.config.discoverRemoteHome) {
      const paths = await this._discoverRemoteHomePaths();
      // Return ALL discovered paths; parallelism is handled by the worker queue.
      return paths;
    }
    return [this.config.remoteBase];
  }

  _wireStreams() {
    for (const s of this.streams) {
      s.on("progress", () => this._recomputeAggregate());
      s.on("log", (l) => this._emitLog(l.level, l.msg, { streamId: l.streamId }));
    }
  }

  async _runOnce() {
    const parallelism = Math.max(1, this.config.parallelism);
    const queue = [...this.streams];
    const running = new Set();

    const runStreamWithRetries = async (stream) => {
      let done = false;
      while (!done && !this._stopRequested) {
        stream.start();
        const { code, signal, error, stderrTail } = await new Promise((resolve) => {
          stream.once("exit", resolve);
        });

        if (this._stopRequested) return;

        if (signal && signal !== "SIGTERM") {
          throw new Error(`rsync killed by signal ${signal}`);
        }
        if (error) throw error;
        if (code === 0) {
          done = true;
          return;
        }

        // Common transient errors: 12 (protocol), 255 (ssh), 30 (timeout), 10 (socket I/O)
        const transient = new Set([10, 12, 30, 255]);
        const effectiveCode = code == null && signal === "SIGTERM" ? 30 : code;
        if (!transient.has(effectiveCode)) {
          const detail = Array.isArray(stderrTail) && stderrTail.length ? `\n${stderrTail.join("\n")}` : "";
          throw new Error(`rsync failed (exit ${code}) for ${stream.remotePath}${detail}`);
        }

        this._emitLog("warn", `transient rsync error exit=${effectiveCode} for ${stream.remotePath}; retrying`);
        await sleep(1000);
      }
    };

    const workers = Array.from({ length: Math.min(parallelism, queue.length) }).map(async () => {
      while (queue.length && !this._stopRequested) {
        const stream = queue.shift();
        if (!stream) return;
        running.add(stream);
        try {
          await runStreamWithRetries(stream);
        } finally {
          running.delete(stream);
        }
      }
    });

    await Promise.all(workers);
  }

  pause() {
    if (this.status !== "running") return;
    this._paused = true;
    for (const s of this.streams) s.pause();
    this.status = "paused";
    this._emitState();
  }

  resume() {
    if (this.status !== "paused") return;
    this._paused = false;
    for (const s of this.streams) s.resume();
    this.status = "running";
    this._emitState();
  }

  stop() {
    this._stopRequested = true;
    for (const s of this.streams) s.stop();
    this.status = "stopping";
    this._emitState();
  }
}

function loadConfigFromEnv(env) {
  const remotePaths = String(env.REMOTE_PATHS || "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);

  const excludeDirs = String(env.EXCLUDE_DIRS || "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);

  const parallelism = Math.max(1, Math.min(16, Number(env.PARALLELISM || 4) || 4));
  const rsyncIdleTimeoutSeconds = Math.max(0, Math.min(24 * 3600, Number(env.RSYNC_IDLE_TIMEOUT_SECONDS || 0) || 0));

  return {
    apiKey: String(env.API_KEY || "").trim(),
    port: Number(env.PORT || 3000) || 3000,
    bindHost: env.BIND_HOST || "0.0.0.0",
    remoteHost: env.REMOTE_HOST,
    remotePort: Number(env.REMOTE_PORT || 22) || 22,
    remoteUser: env.REMOTE_USER || "root",
    sshKeyPath: env.SSH_KEY_PATH || "",
    sshPassword: env.SSH_PASSWORD || "",
    remoteBase: env.REMOTE_BASE || "/home",
    localBase: env.LOCAL_BASE || path.join(process.cwd(), "downloads"),
    parallelism,
    discoverRemoteHome: String(env.DISCOVER_REMOTE_HOME || "true").toLowerCase() === "true",
    remotePaths: remotePaths.length ? remotePaths : null,
    excludes: excludeDirs,
    bwLimitKbps: Number(env.RSYNC_BW_LIMIT || 0) || 0,
    rsyncCompress: String(env.RSYNC_COMPRESS || "false").toLowerCase() === "true",
    rsyncWholeFile: String(env.RSYNC_WHOLE_FILE || "false").toLowerCase() === "true",
    rsyncAcls: String(env.RSYNC_ACL || "true").toLowerCase() === "true",
    rsyncXattrs: String(env.RSYNC_XATTR || "true").toLowerCase() === "true",
    rsyncHardlinks: String(env.RSYNC_HARDLINKS || "true").toLowerCase() === "true",
    rsyncInplace: String(env.RSYNC_INPLACE || "true").toLowerCase() === "true",
    sshCompression: String(env.SSH_COMPRESSION || "false").toLowerCase() === "true",
    speedEwmaAlpha: Number(env.SPEED_EWMA_ALPHA || 0.2) || 0.2,
    rsyncIdleTimeoutSeconds,
    retryMaxAttempts: Number(env.RETRY_MAX_ATTEMPTS || 0) || 0,
    retryBackoffSchedule: env.RETRY_BACKOFF_SCHEDULE || "1,5,10",
    sshControlPersistSeconds: Number(env.SSH_CONTROL_PERSIST_SECONDS || 90) || 90,
    sshConnectTimeoutSeconds: Number(env.SSH_CONNECT_TIMEOUT_SECONDS || 10) || 10
  };
}

module.exports = { SyncManager, loadConfigFromEnv };

