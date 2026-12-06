const { io } = require("socket.io-client");
const crypto = require("node:crypto");
const redisStore = require("../config/redis");
const logger = require("../utils/logger");
const { writeProviderLog } = require("../utils/providerFileLogger");
const { writeMarketLimitsLog, writeMarketLimitsOutcome } = require("../utils/marketLimitsFileLogger");
const { writeBallByBallSocketLog } = require("../utils/ballByBallFileLogger");
const { deleteMarketBetPause } = require("./betPauseCacheService");
const marketSettings = require("./marketSettingsService");
const { integer } = require("../config/env");
const { setBounded } = require("../utils/boundedMap");

let socket;
const eventWriteChains = new Map();
const queuedEventWrites = new Map();
const pendingEventTicks = new Map();
const marketSettingsWrites = new Set();
// Coalesce each event within a short fixed window. Result ticks bypass the delay.
const TICK_COALESCE_MS = integer("PROVIDER_TICK_COALESCE_MS", 100, { min: 0, max: 250 });
let tickPublisher = () => {};
let scorePublisher = () => {};
let rawTickPublisher = () => {};
let resultHandler = async () => {};
let recallHandler = async () => {};
const loggedShapes = new Set();
const rawSocketActivity = [];
const subscribedMarketIds = new Set();
const marketSubscribedAt = new Map();
// Per market, the last-tick time whose silence was already handled, so a dead market is looked
// at once per silence rather than on every sweep.
const silenceHandledAt = new Map();
let silenceTimer;
let silenceSweep;
const lateTickWarnedAt = new Map();
const LATE_TICK_WARN_INTERVAL_MS = 60000;

// Counts every late-tick suspension; warns at most once a minute per market.
function noteLateSuspensions(eventId, suspended, now = Date.now()) {
  if (!suspended?.length) return;
  state.lateTickSuspensions += suspended.length;
  for (const { marketId, group, lateMs } of suspended) {
    if (now - (lateTickWarnedAt.get(marketId) ?? 0) < LATE_TICK_WARN_INTERVAL_MS) continue;
    setBounded(lateTickWarnedAt, marketId, now, 50000);
    logger.warn("[ProviderWS] late tick suspended market", { eventId, marketId, group, lateMs });
  }
}
const scoreHashes = new Map();
const pendingScores = new Map();
let scoreFlushTimer;
let scoreFlushPromise;
const trafficBuckets = new Map();
const SCORE_HASH_LIMIT = integer("SCORE_HASH_CACHE_LIMIT", 50000, { min: 1000 });
const SCORE_PENDING_LIMIT = integer("SCORE_PENDING_LIMIT", 2000, { min: 100 });
const state = {
  connectionRequested: false,
  connected: false,
  socketId: null,
  lastConnectedAt: null,
  lastDisconnectedAt: null,
  lastConnectError: null,
  socketMessageCount: 0,
  tickCount: 0,
  scoreUpdateCount: 0,
  scorePersistedCount: 0,
  scoreUnchangedCount: 0,
  unknownMessageCount: 0,
  persistedTickCount: 0,
  unchangedTickCount: 0,
  failedTickCount: 0,
  // Markets suspended by the late-tick and silent-market rules (see redisStore).
  lateTickSuspensions: 0,
  silentMarketSuspensions: 0,
  lastSilentSuspensionAt: null,
  lastTickAt: null,
  lastTickSummary: null,
};

function recordTraffic(values) {
  const second = Math.floor(Date.now() / 1000);
  const bucket = trafficBuckets.get(second) || {
    ingestedTicks: 0,
    ingestedBytes: 0,
    persistedTicks: 0,
    persistedBytes: 0,
    forwardedEvents: 0,
    forwardedBytes: 0,
  };
  for (const [key, value] of Object.entries(values)) bucket[key] = (bucket[key] || 0) + value;
  trafficBuckets.set(second, bucket);
  for (const key of trafficBuckets.keys()) if (key < second - 59) trafficBuckets.delete(key);
}

function trafficStatus() {
  const second = Math.floor(Date.now() / 1000);
  for (const key of trafficBuckets.keys()) if (key < second - 59) trafficBuckets.delete(key);
  const totals = [...trafficBuckets.values()].reduce(
    (sum, bucket) => {
      for (const key of Object.keys(sum)) sum[key] += bucket[key] || 0;
      return sum;
    },
    {
      ingestedTicks: 0,
      ingestedBytes: 0,
      persistedTicks: 0,
      persistedBytes: 0,
      forwardedEvents: 0,
      forwardedBytes: 0,
    },
  );
  return {
    windowSeconds: 60,
    ...totals,
    ingestedTicksPerSecond: Number((totals.ingestedTicks / 60).toFixed(2)),
    persistedTicksPerSecond: Number((totals.persistedTicks / 60).toFixed(2)),
    forwardedEventsPerSecond: Number((totals.forwardedEvents / 60).toFixed(2)),
  };
}

function byteSize(value) {
  return Buffer.byteLength(JSON.stringify(value) || "");
}

const INGESTED_BYTE_SAMPLE_INTERVAL_MS = integer("PROVIDER_TICK_BYTE_SAMPLE_MS", 1000, { min: 0 });
let ingestedByteSample = { bytesPerMessage: 0, sampledAt: 0 };

// Exact JSON.stringify sizing runs on every raw socket message otherwise, which is
// pure synchronous CPU on the tick ingest hot path. Sample it periodically instead
// and extrapolate from the last sample the rest of the time — this feeds an
// approximate traffic metric, not business logic, so the estimate is acceptable.
function estimateIngestedBytes(data, messageCount) {
  const now = Date.now();
  if (now - ingestedByteSample.sampledAt >= INGESTED_BYTE_SAMPLE_INTERVAL_MS) {
    const bytes = byteSize(data);
    ingestedByteSample = { bytesPerMessage: messageCount ? bytes / messageCount : bytes, sampledAt: now };
    return bytes;
  }
  return Math.round(ingestedByteSample.bytesPerMessage * messageCount);
}

function summarize(item) {
  if (!item || typeof item !== "object") return { type: typeof item };
  return {
    eid: item.eid ?? null,
    mid: item.mid ?? null,
    name: item.na ?? null,
    status: item.s ?? null,
    ts: item.t ?? null,
    level: item.level ?? null,
  };
}

function isResultTick(item) {
  return Boolean(item && item.mid != null && item.go === true);
}

function collectOddsTicks(value, output = [], visited = new Set()) {
  if (!value || typeof value !== "object" || visited.has(value)) return output;
  visited.add(value);
  if (Array.isArray(value)) {
    value.forEach((item) => collectOddsTicks(item, output, visited));
    return output;
  }
  if (value.eid != null && value.mid != null) {
    output.push(value);
    return output;
  }
  Object.values(value).forEach((item) => collectOddsTicks(item, output, visited));
  return output;
}

function collectScores(value) {
  const score = value?.message?.score;
  return Array.isArray(score) ? score : score && typeof score === "object" ? [score] : [];
}

async function persistScores(scores, receivedAtMs = Date.now()) {
  // A provider packet can contain the same event more than once. Keep only its
  // final scorecard and avoid rewriting/re-emitting unchanged HTML heartbeats.
  const latestByEvent = new Map();
  for (const score of scores || []) {
    const eventId = String(score?.eid ?? score?.eventId ?? "").trim();
    const html = score?.data ?? score?.html ?? score?.scorecard;
    if (/^\d+$/.test(eventId) && typeof html === "string" && html.trim()) {
      latestByEvent.set(eventId, score);
    }
  }
  const writes = [...latestByEvent.entries()].map(async ([eventId, score]) => {
    const html = score?.data ?? score?.html ?? score?.scorecard;
    const hash = crypto.createHash("sha1").update(html).digest("base64url");
    if (scoreHashes.get(eventId) === hash) {
      state.scoreUnchangedCount += 1;
      return false;
    }
    setBounded(scoreHashes, eventId, hash, SCORE_HASH_LIMIT);
    try {
      const payload = await redisStore.writeScore(score);
      if (!payload) {
        if (scoreHashes.get(eventId) === hash) scoreHashes.delete(eventId);
        return false;
      }
      state.scorePersistedCount += 1;
      const payloadBytes = byteSize(payload);
      recordTraffic({ persistedBytes: payloadBytes, forwardedEvents: 1, forwardedBytes: payloadBytes });
      scorePublisher(String(payload.eid), payload, receivedAtMs);
      return true;
    } catch (error) {
      if (scoreHashes.get(eventId) === hash) scoreHashes.delete(eventId);
      logger.error("[ProviderWS] scorecard write failed", { error: error.message });
      return false;
    }
  });
  await Promise.allSettled(writes);
}

function enqueueScores(scores, receivedAtMs = Date.now()) {
  for (const score of scores || []) {
    const eventId = String(score?.eid ?? score?.eventId ?? "").trim();
    const html = score?.data ?? score?.html ?? score?.scorecard;
    if (/^\d+$/.test(eventId) && typeof html === "string" && html.trim()) {
      setBounded(pendingScores, eventId, { score, receivedAtMs }, SCORE_PENDING_LIMIT);
    }
  }
  if (scoreFlushPromise || scoreFlushTimer || !pendingScores.size) return;
  scoreFlushTimer = setTimeout(flushPendingScores, TICK_COALESCE_MS);
  scoreFlushTimer.unref?.();
}

function flushPendingScores() {
  if (scoreFlushPromise || !pendingScores.size) return scoreFlushPromise || Promise.resolve();
  if (scoreFlushTimer) clearTimeout(scoreFlushTimer);
  scoreFlushTimer = undefined;
  const batch = [...pendingScores.values()];
  pendingScores.clear();
  const receivedAtMs = Math.min(...batch.map((entry) => entry.receivedAtMs));
  const write = persistScores(
    batch.map((entry) => entry.score),
    receivedAtMs,
  );
  scoreFlushPromise = write;
  const advance = () => {
    if (scoreFlushPromise !== write) return;
    scoreFlushPromise = undefined;
    if (pendingScores.size) {
      scoreFlushTimer = setTimeout(flushPendingScores, 0);
      scoreFlushTimer.unref?.();
    }
  };
  write.then(advance, advance);
  return write;
}

function messageShape(value) {
  const keys = value && typeof value === "object" && !Array.isArray(value) ? Object.keys(value).sort() : [];
  const messageKeys =
    value?.message && typeof value.message === "object" && !Array.isArray(value.message)
      ? Object.keys(value.message).sort()
      : [];
  return { type: Array.isArray(value) ? "array" : typeof value, keys, messageKeys };
}

function logShape(classification, value) {
  const shape = messageShape(value);
  const signature = `${classification}:${shape.type}:${shape.keys.join(",")}:${shape.messageKeys.join(",")}`;
  if (loggedShapes.has(signature) || loggedShapes.size >= 20) return;
  loggedShapes.add(signature);
  writeProviderLog("provider.socket.shape", { classification, ...shape });
}

function logRawSocketPayload(data, event = "tick") {
  for (const item of collectOddsTicks(data)) {
    if (!/-(F2|F3|OE|KD|MT|BB|CC)$/i.test(String(item.mid))) continue;
    const finalOrResult = item.go === true || item.rt === true || (item.res != null && String(item.res).trim() !== "");
    if (!finalOrResult) continue;
    // Keep every field of the matching market, without logging unrelated batch entries.
    rawSocketActivity.unshift({ timestamp: new Date().toISOString(), event, payload: item });
    rawSocketActivity.splice(500);
    writeProviderLog("provider.socket.raw", { event, payload: item });
  }
}

function payloadContainsMarket(value, marketId, visited = new Set()) {
  if (!value || typeof value !== "object" || visited.has(value)) return false;
  visited.add(value);
  if (value.mid != null && String(value.mid) === String(marketId)) return true;
  return Object.values(value).some((item) => payloadContainsMarket(item, marketId, visited));
}

function getRawSocketPayloads(marketId, limit = 20) {
  const boundedLimit = Math.max(1, Math.min(100, Number(limit) || 20));
  return rawSocketActivity
    .filter((record) => payloadContainsMarket(record.payload, marketId))
    .slice(0, boundedLimit);
}

function logSocketTiming(details) {
  if (String(process.env.PROVIDER_LOG_SOCKET_TIMINGS || "false").toLowerCase() !== "true") return;
  writeProviderLog("provider.socket.timing", details);
}

async function persist(items, receivedAtMs = Date.now()) {
  const resultTicks = new Map();
  const writeStartedAt = Date.now();
  try {
    const result = await redisStore.writeTicks(items, { receivedAtMs });
    const accepted = result.accepted || [];
    noteLateSuspensions(String(items[0]?.eid ?? ""), result.lateSuspended);
    if (result.changed) state.persistedTickCount += accepted.length;
    else state.unchangedTickCount += accepted.length;
    state.failedTickCount += (result.rejected || []).length;
    if (result.payload && accepted.length) {
      if (result.changed)
        recordTraffic({ persistedTicks: accepted.length, persistedBytes: result.persistedBytes || 0 });
      const lastWriteCompletedAt = Date.now();
      for (const item of accepted) {
        const providerTimestamp = Number(item.t);
        logSocketTiming({
          eventId: String(item.eid),
          marketId: String(item.mid),
          providerTimestamp: Number.isFinite(providerTimestamp) ? providerTimestamp : null,
          receivedAt: new Date(receivedAtMs).toISOString(),
          providerToBackendMs: Number.isFinite(providerTimestamp)
            ? Math.max(0, receivedAtMs - providerTimestamp)
            : null,
          queueDelayMs: writeStartedAt - receivedAtMs,
          redisWriteMs: lastWriteCompletedAt - writeStartedAt,
          batchMarkets: accepted.length,
        });
        if (isResultTick(item)) resultTicks.set(String(item.mid), item);
      }
      if (result.changed) {
        const eventId = String(accepted[0].eid);
        const emitStartedAt = Date.now();
        tickPublisher(eventId, result.payload, receivedAtMs);
        recordTraffic({
          forwardedEvents: 1,
          forwardedBytes: byteSize(result.payload),
        });
        logSocketTiming({
          eventId,
          marketId: String(accepted.at(-1).mid),
          stage: "frontend.emit",
          backendProcessingMs: emitStartedAt - receivedAtMs,
          postRedisToEmitMs: emitStartedAt - lastWriteCompletedAt,
          emitCallMs: Date.now() - emitStartedAt,
          batchMarkets: accepted.length,
        });
      }
    }
  } catch (error) {
    state.failedTickCount += items.length;
    logger.error("[ProviderWS] Redis batch write failed", { error: error.message, ticks: items.length });
  }
  if (resultTicks.size) {
    try {
      // Preserve the complete terminal tick so result settlement can use `res`
      // immediately instead of waiting for the provider results endpoint.
      await resultHandler([...resultTicks.values()]);
    } catch (error) {
      logger.error("[ProviderWS] game-over cleanup handler failed", {
        marketIds: [...resultTicks.keys()],
        error: error.message,
      });
    }
  }
  // Read from every received tick, not only those Redis accepted: a recall can arrive for a
  // market whose snapshot was already removed. Not awaited, so recall lookups never delay odds.
  const recallTicks = items.filter((item) => item?.mid != null && item.rt === true);
  if (recallTicks.length) {
    Promise.resolve()
      .then(() => recallHandler(recallTicks))
      .catch((error) => {
        logger.error("[ProviderWS] result recall handler failed", {
          marketIds: recallTicks.map((item) => String(item.mid)),
          error: error.message,
        });
      });
  }
}

function enqueueEventTicks(eventId, items, receivedAtMs) {
  const key = String(eventId);
  let pending = pendingEventTicks.get(key);
  if (!pending) {
    pending = { items: new Map(), receivedAtMs, timer: null, immediate: false };
    pendingEventTicks.set(key, pending);
  }
  pending.receivedAtMs = Math.min(pending.receivedAtMs, receivedAtMs);
  for (const item of items || []) {
    const marketId = String(item.mid);
    const current = pending.items.get(marketId);
    // Settlement must never be replaced by a late non-result update in the same window.
    if (!isResultTick(current) || isResultTick(item)) pending.items.set(marketId, item);
  }
  const resultTick = (items || []).some(isResultTick);
  pending.immediate ||= resultTick;
  if (pending.immediate) {
    if (pending.timer) clearTimeout(pending.timer);
    pending.timer = setTimeout(() => flushPendingEvent(key), 0);
    pending.timer.unref?.();
  } else if (!pending.timer) {
    // This is a fixed window from the first tick, not a debounce. Restarting the
    // timer for every update can starve a busy event indefinitely.
    pending.timer = setTimeout(() => flushPendingEvent(key), TICK_COALESCE_MS);
    pending.timer.unref?.();
  }
}

function mergeEventWrite(target, source) {
  target.receivedAtMs = Math.min(target.receivedAtMs, source.receivedAtMs);
  for (const item of source.items.values()) {
    const marketId = String(item.mid);
    const current = target.items.get(marketId);
    // Never let a later non-result update replace a settlement waiting for Redis.
    if (!isResultTick(current) || isResultTick(item)) target.items.set(marketId, item);
  }
  return target;
}

function startEventWrite(key, batch) {
  const write = Promise.resolve().then(() => persist([...batch.items.values()], batch.receivedAtMs));
  eventWriteChains.set(key, write);
  const advance = () => {
    if (eventWriteChains.get(key) !== write) return;
    const queued = queuedEventWrites.get(key);
    if (queued) {
      queuedEventWrites.delete(key);
      startEventWrite(key, queued);
    } else {
      eventWriteChains.delete(key);
    }
  };
  write.then(advance, advance);
  return write;
}

function flushPendingEvent(key) {
  const pending = pendingEventTicks.get(key);
  if (!pending) return eventWriteChains.get(key) || Promise.resolve();
  pendingEventTicks.delete(key);
  if (pending.timer) clearTimeout(pending.timer);
  const active = eventWriteChains.get(key);
  if (!active) return startEventWrite(key, pending);
  const queued = queuedEventWrites.get(key);
  if (queued) mergeEventWrite(queued, pending);
  else queuedEventWrites.set(key, pending);
  return active;
}

// Shared by the `market` room and the one-time settings fetch: persist limits, then push the
// updated payload to subscribed frontends.
function applyMarketSettings(item) {
  return redisStore
    .writeMarketSettings(item)
    .then((update) => {
      if (update?.payload) tickPublisher(update.eventId, update.payload);
      return update;
    })
    .catch((error) => {
      logger.error("[ProviderWS] market settings write failed", {
        eventId: item?.eid ?? null,
        marketId: item?.mid ?? null,
        error: error.message,
      });
      throw error;
    });
}

function trackedApplyMarketSettings(item) {
  const write = applyMarketSettings(item);
  marketSettingsWrites.add(write);
  // then(done, done), not finally: a finally chain re-rejects with nobody listening (unhandled rejection).
  const done = () => marketSettingsWrites.delete(write);
  write.then(done, done);
  return write;
}

function connectSocket() {
  state.connectionRequested = true;
  startSilenceSweep();
  if (socket) {
    if (!socket.connected && !socket.active) socket.connect();
    return socket;
  }
  const url = process.env.PROVIDER_SOCKET_URL;
  if (!url) {
    logger.warn("[ProviderWS] PROVIDER_SOCKET_URL is not set");
    return null;
  }
  socket = io(url, {
    path: process.env.PROVIDER_SOCKET_PATH || "/stream",
    transports: ["websocket"],
    reconnection: true,
    reconnectionAttempts: Infinity,
    reconnectionDelay: integer("PROVIDER_SOCKET_RECONNECT_DELAY_MS", 1000, { min: 100 }),
    reconnectionDelayMax: integer("PROVIDER_SOCKET_RECONNECT_DELAY_MAX_MS", 10000, { min: 1000 }),
    timeout: integer("PROVIDER_SOCKET_TIMEOUT_MS", 15000, { min: 1000 }),
    extraHeaders: {
      "x-api-key": process.env.PROVIDER_TOKEN || process.env.PROVIDER_X_API_KEY || "dummy_key",
    },
  });
  socket.on("connect", () => {
    const reconnected = state.lastConnectedAt !== null;
    state.connected = true;
    state.socketId = socket.id;
    state.lastConnectedAt = new Date().toISOString();
    state.lastConnectError = null;
    logger.info("[ProviderWS] connected", { socketId: socket.id });
    if (subscribedMarketIds.size) {
      const now = Date.now();
      for (const id of subscribedMarketIds) marketSubscribedAt.set(id, now);
      socket.emit("subscribe", [...subscribedMarketIds]);
      if (reconnected) {
        void marketSettings.refreshSettings([...subscribedMarketIds], trackedApplyMarketSettings)
          .catch((error) => logger.error("[MarketSettings] reconnect refresh failed", {
            markets: subscribedMarketIds.size,
            error: error.message,
          }));
      }
    }
  });
  socket.on("tick", (data) => {
    const receivedAtMs = Date.now();
    logRawSocketPayload(data, "tick");
    const messages = Array.isArray(data) ? data : [data];
    state.socketMessageCount += messages.length;
    const oddsTicks = collectOddsTicks(data);
    recordTraffic({
      ingestedTicks: oddsTicks.length,
      ingestedBytes: estimateIngestedBytes(data, messages.length),
    });
    const scores = messages.flatMap(collectScores);
    if (scores.length) {
      state.scoreUpdateCount += scores.length;
      logShape("score", messages[0]);
      enqueueScores(scores, receivedAtMs);
    }
    if (oddsTicks.length) {
      for (const item of oddsTicks) {
        writeBallByBallSocketLog(item);
        try {
          rawTickPublisher(item, receivedAtMs);
        } catch (error) {
          logger.error("[ProviderWS] raw tick publish failed", { error: error.message });
        }
      }
      state.tickCount += oddsTicks.length;
      state.lastTickAt = new Date().toISOString();
      state.lastTickSummary = summarize(oddsTicks.at(-1));
      logShape("odds", messages[0]);
      const ticksByEvent = new Map();
      for (const item of oddsTicks) {
        const eventId = String(item.eid);
        if (!ticksByEvent.has(eventId)) ticksByEvent.set(eventId, []);
        ticksByEvent.get(eventId).push(item);
      }
      for (const [eventId, eventTicks] of ticksByEvent) {
        enqueueEventTicks(eventId, eventTicks, receivedAtMs);
      }
    }
    if (!scores.length && !oddsTicks.length) {
      state.unknownMessageCount += messages.length;
      logShape("unknown", messages[0]);
    }
  });
  socket.on("market", (data) => {
    logRawSocketPayload(data, "market");
    for (const item of Array.isArray(data) ? data : [data]) {
      writeMarketLimitsLog(item);
      const cacheDelete = deleteMarketBetPause(item).catch((error) =>
        logger.error("[BetPauseCache] market key deletion failed", {
          eventId: item?.eid ?? null,
          marketId: item?.mid ?? null,
          error: error.message,
        }),
      );
      marketSettings.noteRoomUpdate(item?.mid);
      const settingsWrite = applyMarketSettings(item)
        .then((update) => writeMarketLimitsOutcome(update ? "SAVED" : "IGNORED", item))
        .catch((error) => {
          writeMarketLimitsOutcome("RETRYING", item, error);
          marketSettings.queueRefresh([item?.mid], trackedApplyMarketSettings);
        });
      const write = Promise.allSettled([cacheDelete, settingsWrite]);
      marketSettingsWrites.add(write);
      void write.finally(() => marketSettingsWrites.delete(write));
    }
  });
  socket.on("disconnect", (reason) => {
    state.connected = false;
    state.socketId = null;
    state.lastDisconnectedAt = new Date().toISOString();
    logger.warn("[ProviderWS] disconnected", { reason });
  });
  socket.on("connect_error", (error) => {
    state.connected = false;
    state.lastConnectError = error.message;
    logger.error("[ProviderWS] connection error", { error: error.message });
  });
  return socket;
}

function subscribeMarkets(ids) {
  const fresh = [
    ...new Set(
      (ids || [])
        .map(String)
        .map((id) => id.trim())
        .filter(redisStore.validMarketIdentifier),
    ),
  ].filter((id) => !subscribedMarketIds.has(id));
  const now = Date.now();
  fresh.forEach((id) => {
    subscribedMarketIds.add(id);
    marketSubscribedAt.set(id, now);
  });
  if (!fresh.length) return [];
  const current = connectSocket();
  if (current?.connected) current.emit("subscribe", fresh);
  return fresh;
}

function unsubscribeMarkets(ids) {
  const removed = [
    ...new Set(
      (ids || [])
        .map(String)
        .map((id) => id.trim())
        .filter(redisStore.validMarketIdentifier),
    ),
  ].filter((id) => subscribedMarketIds.delete(id));
  removed.forEach((id) => {
    marketSubscribedAt.delete(id);
    silenceHandledAt.delete(id);
  });
  redisStore.clearTickActivity(removed);
  marketSettings.forgetMarkets(removed);
  if (!removed.length) return [];
  if (socket?.connected) socket.emit("unsubscribe", removed);
  return removed;
}

// A subscribed market with no tick for TICK_SILENCE_SUSPEND_MS (counted from its subscription
// when it has not ticked since) is suspended and pushed to frontends. 0 disables.
function sweepSilentMarkets(now = Date.now()) {
  const limitMs = integer("TICK_SILENCE_SUSPEND_MS", 10000, { min: 0 });
  if (!limitMs || silenceSweep) return silenceSweep ?? Promise.resolve([]);
  const silent = new Map();
  for (const id of subscribedMarketIds) {
    const lastMs = Math.max(redisStore.getLastTickMs(id) ?? 0, marketSubscribedAt.get(id) ?? 0);
    if (now - lastMs > limitMs && silenceHandledAt.get(id) !== lastMs) silent.set(id, lastMs);
  }
  if (!silent.size) return Promise.resolve([]);
  silenceSweep = redisStore
    .suspendSilentMarkets([...silent.keys()])
    .then(({ updates, checked }) => {
      for (const id of checked) silenceHandledAt.set(id, silent.get(id));
      for (const update of updates) {
        tickPublisher(update.eventId, update.payload);
        state.silentMarketSuspensions += update.marketIds.length;
        state.lastSilentSuspensionAt = new Date(now).toISOString();
        logger.info("[ProviderWS] silent markets suspended", {
          eventId: update.eventId,
          marketIds: update.marketIds,
          silentForMs: update.marketIds.map((id) => now - silent.get(id)),
        });
      }
      return updates;
    })
    .catch((error) => {
      logger.error("[ProviderWS] silent-market suspension failed", { markets: silent.size, error: error.message });
      return [];
    })
    .finally(() => {
      silenceSweep = undefined;
    });
  return silenceSweep;
}

function startSilenceSweep() {
  if (silenceTimer) return;
  silenceTimer = setInterval(
    () => void sweepSilentMarkets(),
    integer("TICK_SILENCE_SWEEP_MS", 2000, { min: 500 }),
  );
  silenceTimer.unref?.();
}

function reconnectSocket() {
  state.connectionRequested = true;
  if (!socket) return connectSocket();
  socket.disconnect();
  socket.connect();
  return socket;
}

async function stopSocket() {
  state.connectionRequested = false;
  if (silenceTimer) clearInterval(silenceTimer);
  silenceTimer = undefined;
  if (silenceSweep) await silenceSweep;
  if (socket) {
    socket.disconnect();
    socket = undefined;
  }
  if (scoreFlushTimer) clearTimeout(scoreFlushTimer);
  scoreFlushTimer = undefined;
  while (scoreFlushPromise || pendingScores.size) {
    if (!scoreFlushPromise) flushPendingScores();
    if (scoreFlushPromise) await Promise.allSettled([scoreFlushPromise]);
  }
  await Promise.allSettled([...pendingEventTicks.keys()].map(flushPendingEvent));
  // Completing an active write may promote its single queued replacement.
  while (eventWriteChains.size) await Promise.allSettled([...eventWriteChains.values()]);
  await Promise.allSettled([...marketSettingsWrites]);
}

function getSocketStatus() {
  return {
    ...state,
    subscribedCount: subscribedMarketIds.size,
    pendingEventCount: pendingEventTicks.size,
    pendingTickCount: [...pendingEventTicks.values()].reduce(
      (total, pending) => total + pending.items.size,
      0,
    ),
    activeEventWriteCount: eventWriteChains.size,
    queuedEventWriteCount: queuedEventWrites.size,
    queuedWriteTickCount: [...queuedEventWrites.values()].reduce(
      (total, pending) => total + pending.items.size,
      0,
    ),
    pendingScoreCount: pendingScores.size,
    scoreWriteActive: Boolean(scoreFlushPromise),
    tickCoalesceMs: TICK_COALESCE_MS,
    traffic: trafficStatus(),
  };
}

module.exports = {
  connectSocket,
  subscribeMarkets,
  unsubscribeMarkets,
  stopSocket,
  getSocketStatus,
  reconnectSocket,
  sweepSilentMarkets,
  applyMarketSettings: trackedApplyMarketSettings,
  getSubscribedMarketIds: () => [...subscribedMarketIds],
  getMarketSubscribedAt: (marketId) => marketSubscribedAt.get(String(marketId)) || null,
  collectOddsTicks,
  collectScores,
  messageShape,
  logRawSocketPayload,
  logSocketTiming,
  getRawSocketPayloads,
  payloadContainsMarket,
  isResultTick,
  enqueueEventTicks,
  setTickPublisher: (publisher) => {
    tickPublisher = typeof publisher === "function" ? publisher : () => {};
  },
  setScorePublisher: (publisher) => {
    scorePublisher = typeof publisher === "function" ? publisher : () => {};
  },
  setRawTickPublisher: (publisher) => {
    rawTickPublisher = typeof publisher === "function" ? publisher : () => {};
  },
  setResultHandler: (handler) => {
    resultHandler = typeof handler === "function" ? handler : async () => {};
  },
  setRecallHandler: (handler) => {
    recallHandler = typeof handler === "function" ? handler : async () => {};
  },
};
