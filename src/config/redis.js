const { createClient } = require("redis");
const { getSourcePool } = require("./sourceDb");
const Market = require("../models/Market");
const provider = require("../services/providerApi");
const { supportsFancyNameRepair, isFallbackFancyName } = require("../services/fancyNameService");
const logger = require("../utils/logger");
const { integer } = require("./env");
const { setBounded } = require("../utils/boundedMap");
const { MIRROR_MIN_MAX_BET, providerLimits, persistLimits, isMirrorMatchOdds, storedMaxBet } = require("../utils/marketLimits");
const top6060Cache = require("../services/top6060SettingsCache");
const marketTrace = require("../utils/marketTrace");
const { audit } = require("../utils/eventAudit");
const closedFancies = require("../services/closedFancyTracker");
const { isSettledMatchOdds } = require("../utils/primaryMarket");

let client;
let connecting;
let readClient;
let readConnecting;
const marketCache = new Map();
const runnerNameCache = new Map();
const runnerNameLoads = new Map();
// Markets whose runner names neither the database nor the provider had, with when to ask again.
const runnerNameMisses = new Map();
const RUNNER_NAME_MISS_MS = 60000;
const eventPayloadCache = new Map();
const publicEventMetadata = new Map();
const tickActivity = new Map();
const lastTickAt = new Map();
const eventLocks = new Map();
const eventMetadataLocks = new Map();
const CACHE_LIMIT = integer("REDIS_MEMORY_CACHE_LIMIT", 50000, { min: 1000 });
const EVENT_TTL_SECONDS = integer("REDIS_EVENT_TTL_SECONDS", 86400, { min: 60 });
const EVENT_METADATA_TTL_SECONDS = integer("REDIS_EVENT_METADATA_TTL_SECONDS", 172800, { min: 300 });
const SCORE_TTL_SECONDS = integer("REDIS_SCORE_TTL_SECONDS", 86400, { min: 60 });
const ACTIVE_MATCH_TTL_SECONDS = integer("REDIS_ACTIVE_MATCH_TTL_SECONDS", 172800, { min: 300 });
const TERMINAL_BALL_BY_BALL_KEY_PREFIX = "Terminal-BallByBall-Rs:";
const TERMINAL_BALL_BY_BALL_AT_KEY_PREFIX = "Terminal-BallByBall-At-Rs:";
const TERMINAL_LINE_MARKET_KEY_PREFIX = "Terminal-LineMarket-Rs:";
const UNAVAILABLE_LINE_MARKET_KEY_PREFIX = "Unavailable-LineMarket-Rs:";
const SUSPENDED_LINE_MARKET_KEY_PREFIX = "Suspended-LineMarket-Rs:";

const PAYLOAD_GROUPS = [
  "Odds",
  "Bookmaker",
  "LineMarket",
  "Fancy2",
  "Meter",
  "Khado",
  "OddEven",
  "OtherMarket",
  "Fancy3",
  "CricketCasino",
  "BallByBall",
];

// Serializes every read-modify-write against one event's Redis payload (tick writes,
// market removals, event deletion) so concurrent callers can't race and clobber
// each other's update. Keyed per event so unrelated events never block each other.
function withEventLock(eventId, fn) {
  const key = String(eventId);
  const previousTail = (eventLocks.get(key) || Promise.resolve()).catch(() => {});
  const result = previousTail.then(fn);
  const tail = result.catch(() => {});
  eventLocks.set(key, tail);
  tail.finally(() => {
    if (eventLocks.get(key) === tail) eventLocks.delete(key);
  });
  return result;
}

function withEventMetadataLock(sportId, fn) {
  const key = String(sportId);
  const previousTail = (eventMetadataLocks.get(key) || Promise.resolve()).catch(() => {});
  const result = previousTail.then(fn);
  const tail = result.catch(() => {});
  eventMetadataLocks.set(key, tail);
  tail.finally(() => {
    if (eventMetadataLocks.get(key) === tail) eventMetadataLocks.delete(key);
  });
  return result;
}

function emptyEventPayload() {
  return Object.fromEntries(PAYLOAD_GROUPS.map((group) => [group, []]));
}

function scoreKey(eventId) {
  return `${process.env.REDIS_SCORE_KEY_PREFIX || "Score-Rs:"}${eventId}`;
}

function eventMetadataKey(sportId) {
  return `${process.env.REDIS_EVENT_METADATA_KEY_PREFIX || "Events-Rs:"}${sportId}`;
}

function discoveryEventMetadataKey(sportId) {
  return `${process.env.REDIS_DISCOVERY_EVENT_METADATA_KEY_PREFIX || "Discovery-Events-Rs:"}${sportId}`;
}

function activeMatchKey(sportId) {
  return `${process.env.REDIS_ACTIVE_MATCH_KEY_PREFIX || "ActiveMatches-Rs:"}${sportId}`;
}

function activeMatchProjection(event, snapshot) {
  // Loaded lazily to avoid a module-initialization cycle: dashboardService uses this Redis store.
  const { activeMatchEntryFromCache } = require("../services/dashboardService");
  return activeMatchEntryFromCache(event, snapshot);
}

async function reconcileActiveMatchProjection(redis, sportId, rows) {
  const key = activeMatchKey(sportId);
  const existing = await redis.hGetAll(key);
  const activeIds = new Set(rows.map((event) => String(event.eventId)));
  const payloads = new Map();
  const missingEventIds = [];
  for (const event of rows) {
    const eventId = String(event.eventId);
    const cached = eventPayloadCache.get(eventId);
    if (cached) payloads.set(eventId, cached);
    else missingEventIds.push(eventId);
  }
  if (missingEventIds.length) {
    const prefix = process.env.REDIS_TICK_KEY_PREFIX || "Data-Rs:";
    const snapshots = await redis.mGet(missingEventIds.map((eventId) => `${prefix}${eventId}`));
    for (let index = 0; index < missingEventIds.length; index += 1) {
      const value = snapshots[index];
      if (!value) continue;
      try {
        const eventId = missingEventIds[index];
        const payload = normalizeEventPayload(JSON.parse(value));
        payloads.set(eventId, payload);
        setBounded(eventPayloadCache, eventId, payload, CACHE_LIMIT);
      } catch {
        // A malformed event snapshot must not prevent the remaining projection
        // entries from being reconciled.
      }
    }
  }
  const transaction = redis.multi();
  transaction.hSet(key, "_meta", JSON.stringify({ sportId, updatedAt: new Date().toISOString() }));
  for (const event of rows) {
    const eventId = String(event.eventId);
    let entry = null;
    const emptyProjection = activeMatchProjection(event, null);
    const payload = payloads.get(eventId);
    if (payload) entry = activeMatchProjection(event, payload);
    if (!entry && existing[eventId]) {
      try {
        entry = {
          ...JSON.parse(existing[eventId]),
          matchName: event.eventName ?? null,
          openDate: event.openDate ?? null,
          inPlay: Boolean(event.inPlay),
          matchId: Number(event.eventId),
          li: event.seriesId == null ? null : Number(event.seriesId),
        };
      } catch {
        entry = null;
      }
    }
    entry ||= emptyProjection;
    if (entry) transaction.hSet(key, eventId, JSON.stringify(entry));
    else transaction.hDel(key, eventId);
  }
  const staleFields = Object.keys(existing).filter((field) => field !== "_meta" && !activeIds.has(field));
  if (staleFields.length) transaction.hDel(key, staleFields);
  transaction.expire(key, ACTIVE_MATCH_TTL_SECONDS);
  await transaction.exec();
}

async function writeEventMetadata(events, sportIds, keyForSport, lockNamespace) {
  const redis = await getRedisClient();
  if (!redis?.isOpen) return { sports: 0, events: 0 };
  const requestedSports = [...new Set((sportIds || []).map(Number).filter(Number.isInteger))];
  const bySport = new Map(requestedSports.map((sportId) => [sportId, []]));
  for (const event of events || []) {
    const sportId = Number(event?.sportId);
    if (!Number.isInteger(sportId) || !bySport.has(sportId)) continue;
    bySport.get(sportId).push({
      eventId: Number(event.eventId),
      eventName: String(event.eventName || "").trim(),
      sportId,
      seriesId: Number(event.seriesId),
      openDate: event.openDate ?? null,
      inPlay: Boolean(event.inPlay),
      gameOver: Boolean(event.gameOver),
    });
  }
  if (!bySport.size) return { sports: 0, events: 0 };
  await Promise.all(
    [...bySport].map(([sportId, rows]) =>
      withEventMetadataLock(`${lockNamespace}:${sportId}`, () =>
        redis.set(keyForSport(sportId), JSON.stringify(rows), {
          EX: EVENT_METADATA_TTL_SECONDS,
        }),
      ),
    ),
  );
  return {
    sports: bySport.size,
    events: [...bySport.values()].reduce((total, rows) => total + rows.length, 0),
  };
}

async function writeEvents(events, sportIds = []) {
  const result = await writeEventMetadata(events, sportIds, eventMetadataKey, "public");
  const requestedSports = [...new Set((sportIds || []).map(Number).filter(Number.isInteger))];
  const bySport = new Map(requestedSports.map((sportId) => [sportId, []]));
  for (const event of events || []) {
    const sportId = Number(event?.sportId);
    if (!bySport.has(sportId)) continue;
    const normalized = {
      eventId: Number(event.eventId),
      eventName: String(event.eventName || "").trim(),
      sportId,
      seriesId: Number(event.seriesId),
      openDate: event.openDate ?? null,
      inPlay: Boolean(event.inPlay),
      gameOver: Boolean(event.gameOver),
    };
    bySport.get(sportId).push(normalized);
    publicEventMetadata.set(String(normalized.eventId), normalized);
  }
  const activeIds = new Set([...bySport.values()].flat().map((event) => String(event.eventId)));
  for (const [eventId, event] of publicEventMetadata) {
    if (requestedSports.includes(event.sportId) && !activeIds.has(eventId)) {
      publicEventMetadata.delete(eventId);
    }
  }
  const redis = await getRedisClient();
  if (redis?.isOpen) {
    await Promise.all(
      [...bySport].map(([sportId, rows]) => reconcileActiveMatchProjection(redis, sportId, rows)),
    );
  }
  return result;
}

async function writeDiscoveryEvents(events, sportIds = []) {
  return writeEventMetadata(events, sportIds, discoveryEventMetadataKey, "discovery");
}

function recordDuration(timings, name, startedAt) {
  if (timings) timings[name] = Number(process.hrtime.bigint() - startedAt) / 1e6;
}

async function getEventMetadata(sportId, keyForSport, timings) {
  const normalized = Number(sportId);
  if (!Number.isInteger(normalized) || normalized <= 0) return null;
  const clientStartedAt = process.hrtime.bigint();
  const redis = await getRedisReadClient();
  recordDuration(timings, "redisClientMs", clientStartedAt);
  if (!redis?.isOpen) return null;
  const commandStartedAt = process.hrtime.bigint();
  const value = await redis.get(keyForSport(normalized));
  recordDuration(timings, "redisEventsCommandMs", commandStartedAt);
  if (value == null) return null;
  const parseStartedAt = process.hrtime.bigint();
  try {
    const events = JSON.parse(value);
    return Array.isArray(events) ? events : null;
  } catch {
    return null;
  } finally {
    recordDuration(timings, "eventsParseMs", parseStartedAt);
  }
}

async function getEvents(sportId, timings) {
  return getEventMetadata(sportId, eventMetadataKey, timings);
}

async function getActiveMatches(sportId, timings) {
  const normalized = Number(sportId);
  if (!Number.isInteger(normalized) || normalized <= 0) return null;
  const clientStartedAt = process.hrtime.bigint();
  const redis = await getRedisReadClient();
  recordDuration(timings, "activeMatchRedisClientMs", clientStartedAt);
  if (!redis?.isOpen) return null;
  const commandStartedAt = process.hrtime.bigint();
  const values = await redis.hGetAll(activeMatchKey(normalized));
  recordDuration(timings, "activeMatchCommandMs", commandStartedAt);
  if (!values._meta) return null;
  const parseStartedAt = process.hrtime.bigint();
  const entries = [];
  for (const [field, value] of Object.entries(values)) {
    if (field === "_meta") continue;
    try {
      entries.push(JSON.parse(value));
    } catch {
      // Ignore one malformed projection instead of failing the entire active-match response.
    }
  }
  recordDuration(timings, "activeMatchParseMs", parseStartedAt);
  return entries;
}

async function getDiscoveryEvents(sportId) {
  return getEventMetadata(sportId, discoveryEventMetadataKey);
}

async function removeEventsFromMetadata(events) {
  const redis = await getRedisClient();
  if (!redis?.isOpen) return 0;
  const bySport = new Map();
  for (const event of events || []) {
    const sportId = Number(event?.sportid ?? event?.sportId);
    const eventId = String(event?.eventid ?? event?.eventId ?? "");
    if (!Number.isInteger(sportId) || !/^\d+$/.test(eventId)) continue;
    if (!bySport.has(sportId)) bySport.set(sportId, new Set());
    bySport.get(sportId).add(eventId);
  }
  const removals = await Promise.all(
    [...bySport].map(([sportId, eventIds]) =>
      withEventMetadataLock(sportId, async () => {
        const key = eventMetadataKey(sportId);
        const value = await redis.get(key);
        if (!value) return 0;
        let rows;
        try {
          rows = JSON.parse(value);
        } catch {
          return 0;
        }
        if (!Array.isArray(rows)) return 0;
        const filtered = rows.filter((event) => !eventIds.has(String(event?.eventId)));
        const removed = rows.length - filtered.length;
        if (removed) await redis.set(key, JSON.stringify(filtered), { EX: EVENT_METADATA_TTL_SECONDS });
        return removed;
      }),
    ),
  );
  return removals.reduce((total, count) => total + count, 0);
}

async function writeScore(score) {
  const eventId = String(score?.eid ?? score?.eventId ?? "").trim();
  const html = score?.data ?? score?.html ?? score?.scorecard;
  if (!/^\d+$/.test(eventId) || typeof html !== "string" || !html.trim()) return null;
  const redis = await getRedisClient();
  if (!redis?.isOpen) return null;
  const payload = { ...score, eid: Number(eventId), data: html, receivedAt: new Date().toISOString() };
  await redis.set(scoreKey(eventId), JSON.stringify(payload), { EX: SCORE_TTL_SECONDS });
  return payload;
}

async function getScore(eventId) {
  const normalized = String(eventId || "").trim();
  if (!/^\d+$/.test(normalized)) return null;
  const redis = await getRedisReadClient();
  if (!redis?.isOpen) return null;
  const value = await redis.get(scoreKey(normalized));
  if (!value) return null;
  try {
    return JSON.parse(value);
  } catch {
    return { eid: Number(normalized), data: value };
  }
}

function validMarketIdentifier(value) {
  const normalized = String(value ?? "")
    .trim()
    .toLowerCase();
  return Boolean(normalized) && !["undefined", "null", "nan"].includes(normalized);
}

function moveTiedMatchLast(payload) {
  if (!Array.isArray(payload?.Odds)) return payload;
  const tied = [];
  const other = [];
  for (const market of payload.Odds) {
    if (
      String(market?.Name ?? market?.name ?? "")
        .trim()
        .toLowerCase() === "tied match"
    )
      tied.push(market);
    else other.push(market);
  }
  payload.Odds = [...other, ...tied];
  return payload;
}

function normalizeEventPayload(payload) {
  const normalized = emptyEventPayload();
  for (const group of PAYLOAD_GROUPS) {
    normalized[group] = Array.isArray(payload?.[group])
      ? payload[group].filter((entry) => validMarketIdentifier(entryMarketId(entry)))
      : [];
  }
  // Move line markets written by older builds out of the generic Odds group immediately.
  const legacyLineMarkets = normalized.Odds.filter((market) => /\bline\b/i.test(String(market?.Name || "")));
  for (const market of legacyLineMarkets) {
    if (!normalized.LineMarket.some((item) => entryMarketId(item) === entryMarketId(market))) {
      normalized.LineMarket.push(market);
    }
  }
  normalized.Odds = normalized.Odds.filter((market) => !/\bline\b/i.test(String(market?.Name || "")));
  const legacyKhado = normalized.Fancy2.filter((entry) => /-KD$/i.test(entryMarketId(entry)));
  for (const entry of legacyKhado) {
    if (!normalized.Khado.some((item) => entryMarketId(item) === entryMarketId(entry))) {
      normalized.Khado.push(entry);
    }
  }
  normalized.Fancy2 = normalized.Fancy2.filter((entry) => !/-KD$/i.test(entryMarketId(entry)));
  const legacyMeter = normalized.Fancy2.filter((entry) => /-MT$/i.test(entryMarketId(entry)));
  for (const entry of legacyMeter) {
    if (!normalized.Meter.some((item) => entryMarketId(item) === entryMarketId(entry))) {
      normalized.Meter.push(entry);
    }
  }
  normalized.Fancy2 = normalized.Fancy2.filter((entry) => !/-MT$/i.test(entryMarketId(entry)));
  // Older builds stored vendor -F3 markets under OtherMarket. Keep genuine
  // OtherMarket rows in place, but migrate -F3 rows into their API contract group.
  const legacyFancy3 = normalized.OtherMarket.filter((entry) => /-F3$/i.test(entryMarketId(entry)));
  for (const entry of legacyFancy3) {
    if (!normalized.Fancy3.some((item) => entryMarketId(item) === entryMarketId(entry))) {
      normalized.Fancy3.push(entry);
    }
  }
  normalized.OtherMarket = normalized.OtherMarket.filter((entry) => !/-F3$/i.test(entryMarketId(entry)));
  return moveTiedMatchLast(normalized);
}

function hasAuthoritativeOddsName(entry) {
  const marketId = entryMarketId(entry).trim();
  const name = String(entry?.Name ?? entry?.name ?? "").trim();
  if (!name) return false;
  return name.toLowerCase() !== `market ${marketId}`.toLowerCase();
}

// The vendor's display order arrives as `di` and is exposed as `srno`. Khado has no `di`: its
// `srno` is the `d` difference badge, not an order, so Khado keeps its own order. Entries without
// a number go last; ties keep their order (Array#sort is stable).
function srnoOrder(group, entries) {
  if (group === "Khado") return entries;
  const rank = (entry) => {
    const value = entry?.srno === "" || entry?.srno == null ? NaN : Number(entry.srno);
    return Number.isFinite(value) ? value : Infinity;
  };
  return entries.sort((left, right) => rank(left) - rank(right) || 0);
}

function frontendEventPayload(payload) {
  const normalized = normalizeEventPayload(payload);
  return Object.fromEntries(
    PAYLOAD_GROUPS.map((group) => [
      group,
      srnoOrder(group, normalized[group]).filter((entry) => {
        const state = String(entry?.status ?? entry?.gstatus ?? entry?.s ?? "")
          .trim()
          .toUpperCase();
        // Line markets are discovered authoritatively over HTTP, but their price
        // stream can pause or resume late. Keep their suspended placeholder
        // visible while subscription recovery waits for the next socket tick.
        if (state === "WAITING" && group !== "LineMarket") return false;
        // Socket odds can arrive before the vendor exposes market/runner metadata.
        // Keep those ticks in Redis, but do not present a generic "Market <id>"
        // as a bettable market until discovery supplies its authoritative name.
        if (group === "Odds" && !hasAuthoritativeOddsName(entry)) return false;
        return true;
      }),
    ]),
  );
}

function redisUrl() {
  if (process.env.REDIS_URL) return process.env.REDIS_URL;
  if (!process.env.REDIS_HOST) return null;
  const username = process.env.REDIS_USERNAME ? encodeURIComponent(process.env.REDIS_USERNAME) : "";
  const password = process.env.REDIS_PASSWORD ? encodeURIComponent(process.env.REDIS_PASSWORD) : "";
  const credentials = username || password ? `${username}:${password}@` : "";
  return `redis://${credentials}${process.env.REDIS_HOST}:${Number(process.env.REDIS_PORT || 6379)}`;
}

async function getRedisClient() {
  if (client?.isOpen) return client;
  if (connecting) return connecting;
  const url = redisUrl();
  if (!url) return null;
  client = createClient({
    url,
    database: Number(process.env.REDIS_DB || 0),
    socket: { connectTimeout: Number(process.env.REDIS_TIMEOUT_MS || 15000) },
  });
  client.on("error", (error) => logger.error("[Redis] client error", { error: error.message }));
  connecting = client
    .connect()
    .then(() => {
      logger.info("[Redis] connected");
      return client;
    })
    .catch((error) => {
      logger.error("[Redis] connection failed", { error: error.message });
      client = undefined;
      return null;
    })
    .finally(() => {
      connecting = undefined;
    });
  return connecting;
}

async function getRedisReadClient() {
  if (readClient?.isOpen) return readClient;
  if (readConnecting) return readConnecting;
  const url = redisUrl();
  if (!url) return null;
  readClient = createClient({
    url,
    database: Number(process.env.REDIS_DB || 0),
    socket: { connectTimeout: Number(process.env.REDIS_TIMEOUT_MS || 15000) },
  });
  readClient.on("error", (error) => logger.error("[RedisRead] client error", { error: error.message }));
  readConnecting = readClient
    .connect()
    .then(() => {
      logger.info("[RedisRead] connected");
      return readClient;
    })
    .catch((error) => {
      logger.error("[RedisRead] connection failed", { error: error.message });
      readClient = undefined;
      return null;
    })
    .finally(() => {
      readConnecting = undefined;
    });
  return readConnecting;
}

async function findMarkets(marketIds) {
  const ids = [...new Set((marketIds || []).map(String).filter(validMarketIdentifier))];
  const found = new Map();
  const missing = [];
  for (const id of ids) {
    if (marketCache.has(id)) found.set(id, marketCache.get(id));
    else missing.push(id);
  }
  if (!missing.length) return found;
  const placeholders = missing.map(() => "?").join(",");
  const [rows] = await getSourcePool().query(
    `SELECT * FROM t_market WHERE marketid IN (${placeholders})`,
    missing,
  );
  for (const row of rows) {
    const id = String(row.marketid);
    const market = Market.fromRow(row);
    found.set(id, market);
    setBounded(marketCache, id, market, CACHE_LIMIT);
  }
  // Line markets can exist in both tables: t_market may contain a stale
  // inactive placeholder while t_matchfancy contains the authoritative active
  // line definition. Always inspect the fancy row before caching the choice.
  const fancyLookupIds = missing;
  const fancyPlaceholders = fancyLookupIds.map(() => "?").join(",");
  const [fancies] = await getSourcePool().query(
    `SELECT f.*, f.fancyid AS marketid, f.name AS marketname,
       COALESCE(f.sportid,e.sportid) AS sportid, e.eventname AS matchname,
       e.open_date AS opendate, e.in_play AS inplay
     FROM t_matchfancy f LEFT JOIN t_event e ON e.eventid=f.eventid
     WHERE f.fancyid IN (${fancyPlaceholders})`,
    fancyLookupIds,
  );
  for (const row of fancies) {
    const id = String(row.marketid);
    const market = Market.fromRow(row);
    const existing = found.get(id);
    const lineMarket = String(row.mtype || row.markettype || "").toLowerCase() === "line-market";
    if (existing && !lineMarket && !(booleanOr(row.isactive, false) && !booleanOr(existing.isactive, false))) continue;
    found.set(id, market);
    setBounded(marketCache, id, market, CACHE_LIMIT);
  }
  // Discovery invalidates every inserted or changed ID, so caching a miss avoids
  // repeated database reads for unsupported provider ticks without hiding new markets.
  for (const id of fancyLookupIds) {
    if (!found.has(id)) setBounded(marketCache, id, null, CACHE_LIMIT);
  }
  return found;
}

function status(value) {
  if (String(value).toUpperCase() === "S") return "SUSPENDED";
  if (String(value).toUpperCase() === "B") return "Ball Running";
  return value == null ? "" : String(value);
}

function numberOr(value, fallback = null) {
  return value == null || value === "" || Number.isNaN(Number(value)) ? fallback : Number(value);
}

function ballByBallMetadata(value) {
  const storedName = String(value || "").trim();
  const match = storedName.match(/^(\d+(?:\.\d+)?)\s+(.+)$/);
  if (!match) {
    return {
      ballLine: null,
      name: /^ball\s*by\s*ball$/i.test(storedName) ? null : storedName || null,
    };
  }
  return { ballLine: Number(match[1]), name: match[2].trim() || null };
}

function terminalBallByBallKey(eventId) {
  return `${TERMINAL_BALL_BY_BALL_KEY_PREFIX}${eventId}`;
}

async function terminalBallByBallMarketIds(redis, eventId) {
  if (typeof redis.sMembers !== "function") return new Set();
  return new Set(await redis.sMembers(terminalBallByBallKey(eventId)));
}

// When each terminal ball-by-ball market was closed (epoch ms, provider time where known), and
// `r:<marketId>` when a live socket tick last reopened it. The vendor reuses market ids: it has
// closed every upcoming ball in bulk and later opened the same ids for real, so a closure only
// blocks evidence older than itself.
function terminalBallByBallAtKey(eventId) {
  return `${TERMINAL_BALL_BY_BALL_AT_KEY_PREFIX}${eventId}`;
}

function providerTimeMs(value) {
  if (value == null || value === "") return null;
  const number = Number(value);
  if (Number.isFinite(number)) return number < 1e12 ? number * 1000 : number;
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : null;
}

async function recordBallByBallClosures(redis, eventId, closedAtById) {
  const entries = Object.entries(closedAtById);
  if (!entries.length || typeof redis.hSet !== "function") return;
  const key = terminalBallByBallAtKey(eventId);
  await redis.hSet(key, Object.fromEntries(entries.map(([id, at]) => [id, String(at)])));
  await redis.expire(key, EVENT_TTL_SECONDS);
}

// A live tick (explicitly open, not game-over/recalled/abandoned) that is newer than the recorded
// closure reopens the market. Members without a recorded closure (written before closures were
// timestamped) are stamped now, so only ticks from here on can reopen them.
async function reopenBallByBallMarkets(redis, eventId, rows, terminalIds) {
  if (!terminalIds.size || typeof redis.hGetAll !== "function") return [];
  const live = rows.filter(
    ({ item, market }) =>
      payloadGroup(item, market) === "BallByBall" &&
      terminalIds.has(String(item.mid)) &&
      explicitActivity(item.s) === true &&
      !terminalBallByBallTick(item),
  );
  if (!live.length) return [];
  const key = terminalBallByBallAtKey(eventId);
  const recorded = await redis.hGetAll(key);
  const unstamped = {};
  const reopened = [];
  for (const { item } of live) {
    const marketId = String(item.mid);
    const closedAt = Number(recorded[marketId]);
    const tickAt = providerTimeMs(item.t);
    if (!Number.isFinite(closedAt)) unstamped[marketId] = Date.now();
    else if (tickAt != null && tickAt > closedAt) reopened.push({ marketId, closedAt, tickAt });
  }
  await recordBallByBallClosures(redis, eventId, unstamped);
  if (!reopened.length) return [];
  const ids = reopened.map(({ marketId }) => marketId);
  await redis.sRem(terminalBallByBallKey(eventId), ids);
  await redis.hDel(key, ids);
  await redis.hSet(key, Object.fromEntries(reopened.map(({ marketId, tickAt }) => [`r:${marketId}`, String(tickAt)])));
  for (const { marketId, closedAt, tickAt } of reopened) {
    terminalIds.delete(marketId);
    marketTrace.trace(
      "bb.reopened",
      { eventId, marketId, closedAt: new Date(closedAt).toISOString(), tickAt: new Date(tickAt).toISOString() },
      { group: "BallByBall" },
    );
  }
  return ids;
}

function terminalLineMarketKey(eventId) {
  return `${TERMINAL_LINE_MARKET_KEY_PREFIX}${eventId}`;
}

function unavailableLineMarketKey(eventId) {
  return `${UNAVAILABLE_LINE_MARKET_KEY_PREFIX}${eventId}`;
}

// Epoch ms at which the socket first reported each line market SUSPENDED in its current
// suspension. Short suspensions are routine pauses in play (observed 9-17 s); a line whose over
// has finished stays SUSPENDED until it is settled, so a suspension outlasting
// LINE_MARKET_SUSPENDED_HIDE_MS hides the line until the socket reopens it.
function suspendedLineMarketKey(eventId) {
  return `${SUSPENDED_LINE_MARKET_KEY_PREFIX}${eventId}`;
}

function textStatus(value) {
  return typeof value === "string" && value.trim() ? value.trim().toUpperCase() : null;
}

async function trackLineSuspensions(redis, eventId, lineRows) {
  if (typeof redis.hGetAll !== "function" || !lineRows.length) return { hide: [], open: [] };
  const suspended = [];
  const open = [];
  for (const { item } of lineRows) {
    const text = textStatus(item.s);
    if (text === "SUSPENDED" && !booleanOr(item.go, false)) suspended.push(String(item.mid));
    else if (text === "OPEN" || explicitActivity(item.s) === true) open.push(String(item.mid));
  }
  if (!suspended.length && !open.length) return { hide: [], open: [] };
  const key = suspendedLineMarketKey(eventId);
  if (open.length) await redis.hDel(key, open);
  if (!suspended.length) return { hide: [], open };
  const since = await redis.hGetAll(key);
  const now = Date.now();
  const hideAfterMs = integer("LINE_MARKET_SUSPENDED_HIDE_MS", 30000, { min: 0 });
  const started = {};
  const hide = [];
  for (const marketId of suspended) {
    const at = Number(since[marketId]);
    if (!Number.isFinite(at)) started[marketId] = String(now);
    else if (now - at >= hideAfterMs) hide.push({ marketId, suspendedForMs: now - at });
  }
  if (Object.keys(started).length) {
    await redis.hSet(key, started);
    await redis.expire(key, EVENT_TTL_SECONDS);
  }
  return { hide, open };
}

// A price refresh over HTTP carries no market or runner status; it must not replace the status
// the socket last reported (e.g. turn a SUSPENDED line back to the stored OPEN).
function hasLineStatus(item) {
  if ([item.sb, item.s, item.status].some((value) => typeof value === "string" && value.trim() !== "")) return true;
  return (Array.isArray(item.r) ? item.r : []).some(
    (runner) => [runner?.sb, runner?.s, runner?.status].some((value) => value != null && value !== ""),
  );
}

function preserveLineStatus(entries, previousEntries) {
  const previous = previousEntries?.[0];
  if (!previous) return;
  const runnerStatus = new Map((previous.runners || []).map((runner) => [String(runner.selectionId), runner.status]));
  for (const entry of entries) {
    entry.status = previous.status;
    for (const runner of entry.runners || []) {
      const prior = runnerStatus.get(String(runner.selectionId));
      if (prior != null) runner.status = prior;
    }
  }
}

// Line markets the socket has finished (terminal) or that are hidden (unavailable), per event.
async function blockedLineMarketIds(eventIds) {
  const redis = await getRedisClient();
  const blocked = new Set();
  if (!redis?.isOpen) return blocked;
  await Promise.all(
    [...new Set((eventIds || []).map(String))].map(async (eventId) => {
      const { terminal, unavailable } = await lineMarketVisibility(redis, eventId);
      for (const marketId of [...terminal, ...unavailable]) blocked.add(marketId);
    }),
  );
  return blocked;
}

async function lineMarketVisibility(redis, eventId) {
  if (typeof redis.sMembers !== "function") return { terminal: new Set(), unavailable: new Set() };
  const [terminal, unavailable] = await Promise.all([
    redis.sMembers(terminalLineMarketKey(eventId)),
    redis.sMembers(unavailableLineMarketKey(eventId)),
  ]);
  return { terminal: new Set(terminal), unavailable: new Set(unavailable) };
}

function explicitActivity(value) {
  if (typeof value === "boolean") return value;
  if (typeof value === "number" && [0, 1].includes(value)) return value === 1;
  if (typeof value === "string" && ["0", "1", "false", "true"].includes(value.toLowerCase())) {
    return booleanOr(value, null);
  }
  return null;
}

function abandoned(item) {
  return String(item?.res ?? "").trim().toLowerCase() === "abandoned";
}

function terminalBallByBallTick(item) {
  // Socket inactivity is authoritative for a ball-by-ball market. Once the
  // socket closes it, discovery/API responses must not resurrect it.
  return !booleanOr(item?.s, true) || booleanOr(item?.go, false) || booleanOr(item?.rt, false) || abandoned(item);
}

function booleanOr(value, fallback = null) {
  if (value == null) return fallback;
  if (Buffer.isBuffer(value)) return value.length ? value[0] !== 0 : fallback;
  if (Array.isArray(value?.data)) return value.data.length ? value.data[0] !== 0 : fallback;
  if (typeof value === "string") return !["0", "false", "no", "off"].includes(value.toLowerCase());
  return Boolean(value);
}

function prices(value) {
  if (!Array.isArray(value)) return [];
  return value.slice(0, 3).map((entry) => ({
    price: numberOr(entry?.price ?? entry?.p, 0),
    size: numberOr(entry?.size ?? entry?.s, 0),
  }));
}

function runnerPrices(runner, side) {
  const exchangeKey = side === "back" ? "availableToBack" : "availableToLay";
  const arrayValue = side === "back" ? runner?.b : runner?.l;
  if (Array.isArray(arrayValue)) return prices(arrayValue);
  if (Array.isArray(runner?.ex?.[exchangeKey])) return prices(runner.ex[exchangeKey]);
  const pricePrefix = side === "back" ? "b" : "l";
  const sizePrefix = side === "back" ? "br" : "lr";
  const hasCompactPrices = [1, 2, 3].some(
    (level) => runner?.[`${pricePrefix}${level}`] != null || runner?.[`${sizePrefix}${level}`] != null,
  );
  if (!hasCompactPrices) return [];
  return [1, 2, 3].map((level) => ({
    price: numberOr(runner?.[`${pricePrefix}${level}`], 0),
    size: numberOr(runner?.[`${sizePrefix}${level}`], 0),
  }));
}

function marketMatchName(item, market) {
  return (
    market.matchname ||
    item.mn ||
    item.matchName ||
    (Array.isArray(item.r)
      ? item.r
          .map((runner) => runner?.na ?? runner?.name)
          .filter(Boolean)
          .join(" v ")
      : "") ||
    null
  );
}

function bookmakerPayload(item, market) {
  const runners = Array.isArray(item.r) ? item.r : [];
  const matchName = marketMatchName(item, market);
  return runners.map((runner) => ({
    mid: String(item.mid),
    t: market.marketname || item.na || "",
    sid: runner?.rid ?? runner?.selectionId ?? null,
    nation: runner?.na ?? runner?.name ?? null,
    b1: numberOr(runner?.b ?? runner?.b1 ?? runner?.back),
    bs1: numberOr(runner?.bs ?? runner?.bs1, 0),
    l1: numberOr(runner?.l ?? runner?.l1 ?? runner?.lay),
    ls1: numberOr(runner?.ls ?? runner?.ls1, 0),
    gstatus: status(runner?.sb ?? runner?.gstatus),
    rem: runner?.rem ?? item.rem ?? null,
    display_message: market.displayMessage ?? null,
    betlock: numberOr(market.betDelay, 0),
    minBet: numberOr(market.minbet),
    maxBet: numberOr(market.maxbet),
    betDelay: numberOr(market.betDelay, 0),
    minBetRate: numberOr(market.minBetRate, 0),
    maxBetRate: numberOr(market.maxBetRate, 0),
    matchName,
    matchId: numberOr(market.eventid, market.eventid),
    isActive: booleanOr(market.isactive),
    isPause: booleanOr(market.isPause ?? market.fancypause, false),
    sportId: numberOr(market.sportid, market.sportid),
  }));
}

function oddsPayload(item, market, runnerNames = runnerNameCache.get(String(item.mid))) {
  const runners = Array.isArray(item.r) ? item.r : [];
  const lineMarket = payloadGroup(item, market) === "LineMarket";
  // `s` can be a boolean activity flag. Only textual status values describe
  // whether a line is open for betting; runner `sb` is also suspension evidence.
  const explicitStatus = [item.sb, item.s, item.status].find(
    (value) => typeof value === "string" && value.trim() !== "",
  );
  const allRunnersSuspended = runners.length > 0 && runners.every(
    (runner) => status(runner.sb ?? runner.s ?? runner.status) === "SUSPENDED",
  );
  const lineStatus = allRunnersSuspended && explicitStatus !== "WAITING"
    ? "SUSPENDED" : status(explicitStatus ?? market.status);
  const marketStatus = lineMarket ? lineStatus : status(item.sb ?? item.s ?? item.status);
  return {
    matchName: marketMatchName(item, market),
    marketId: String(item.mid),
    status: marketStatus,
    inplay: booleanOr(item.ip ?? market.inPlay, false),
    eventTime: market.opendate ?? null,
    lastMatchTime: item.tm ?? null,
    maxBetRate: numberOr(market.maxBetRate, 0),
    minBetRate: numberOr(market.minBetRate, 0),
    betDelay: numberOr(market.betDelay, 0),
    maxBet: numberOr(market.maxbet),
    minBet: numberOr(market.minbet),
    betlock: booleanOr(market.betlock),
    matchId: numberOr(market.eventid, market.eventid),
    display_message: market.displayMessage ?? null,
    runners: runners.map((runner) => ({
      selectionId: runner?.rid ?? runner?.selectionId ?? null,
      handicap: numberOr(runner?.hc ?? runner?.handicap, 0),
      status: lineMarket
        ? marketStatus === "SUSPENDED" ? "SUSPENDED" : status(runner?.sb ?? runner?.s ?? runner?.status ?? "ACTIVE")
        : status(item.sb ?? runner?.s ?? runner?.status ?? "ACTIVE"),
      lastPriceTraded: numberOr(runner?.ltp ?? runner?.lastPriceTraded, 0),
      totalMatched: numberOr(runner?.tv ?? runner?.totalMatched, 0),
      adjustmentFactor: numberOr(runner?.af ?? runner?.adjustmentFactor, 0),
      ex: { availableToBack: runnerPrices(runner, "back"), availableToLay: runnerPrices(runner, "lay") },
      name:
        runner?.na ?? runner?.name ?? runnerNames?.get(String(runner?.rid ?? runner?.selectionId)) ?? null,
    })),
    marketDataDelayed: booleanOr(item.delay ?? item.marketDataDelayed, false),
    Name: market.marketname || item.na || "",
    isActive: booleanOr(market.isactive),
    isPause: booleanOr(market.isPause ?? market.fancypause, false),
    sportId: numberOr(market.sportid, market.sportid),
  };
}

function fancyPayload(item, market) {
  const runner = Array.isArray(item.r) ? item.r[0] || {} : {};
  const marketType = String(market.markettype || market.mtype || item.type || "").toLowerCase();
  const ballByBall =
    marketType === "ball-by-ball" ||
    String(item.mid || "")
      .toUpperCase()
      .endsWith("-BB");
  const cricketCasino = String(item.mid || "")
    .toUpperCase()
    .includes("-CC");
  const casinoRate = cricketCasino ? numberOr(runner.ra ?? item.ra) : null;
  const ballMetadata = ballByBall ? ballByBallMetadata(market.marketname) : null;
  const ballLine = ballByBall ? numberOr(item.ballLine, ballMetadata?.ballLine ?? null) : null;
  const difference = ballByBall
    ? null
    : numberOr(item.d ?? item.di ?? item.srno ?? runner.d ?? runner.di ?? runner.srno);
  return {
    mid: String(item.mid),
    sid: String(runner.rid ?? item.mid),
    nation: ballByBall
      ? ballMetadata?.name || runner.na || item.na || market.marketname || null
      : (runner.na ?? item.na ?? market.marketname ?? null),
    b1: numberOr(runner.b ?? runner.b1 ?? item.b ?? item.b1, casinoRate),
    l1: numberOr(runner.l ?? runner.l1 ?? item.l ?? item.l1),
    bs1: numberOr(runner.bs ?? runner.bs1 ?? item.br ?? item.bs ?? item.bs1, cricketCasino ? null : 0),
    ls1: numberOr(runner.ls ?? runner.ls1 ?? item.lr ?? item.ls ?? item.ls1, cricketCasino ? null : 0),
    gstatus: status(runner.sb ?? item.sb),
    rem: runner.rem ?? item.rem ?? item.res ?? "",
    // Khado's 8/29-style badge arrives as top-level `d`.
    srno: difference == null ? "" : String(difference),
    difference,
    d: difference,
    di: difference,
    ...(ballByBall ? { ballLine } : {}),
    gameover: booleanOr(item.go, false),
    s: booleanOr(item.s, true),
    maxBet: numberOr(market.maxbet),
    minBet: numberOr(market.minbet),
    betDelay: numberOr(market.betDelay, 0),
    matchId: numberOr(market.eventid, market.eventid),
    isActive: booleanOr(market.isactive),
    isShow: booleanOr(market.isShow, true),
    matchName: market.matchname ?? null,
    matchType: market.markettype ?? null,
    maxLiabilityPerMarket: numberOr(market.maximumProfit),
    display_message: market.displayMessage ?? market.remarks ?? null,
    rate: casinoRate,
  };
}

function payloadGroup(item, market) {
  const id = String(item.mid).toUpperCase();
  const name = String(market.marketname || "").toLowerCase();
  const marketType = String(market.markettype || market.mtype || item.type || "").toLowerCase();
  if (id.includes("BM") || name.includes("bookmaker") || name === "toss") return "Bookmaker";
  if (marketType === "line-market" || /\bline\b/.test(name)) return "LineMarket";
  if (id.includes("OE") || name.includes("odd even")) return "OddEven";
  if (id.endsWith("-F3")) return "Fancy3";
  if (name.includes("other market")) return "OtherMarket";
  if (id.includes("BB") || name.includes("ball by ball")) return "BallByBall";
  if (id.includes("-CC") || id.includes("CASINO") || name.includes("casino")) return "CricketCasino";
  if (marketType === "khado" || id.includes("KD") || name.includes("khado")) return "Khado";
  if (marketType === "meter" || id.endsWith("-MT") || /\bmeter\b/.test(name)) return "Meter";
  if (id.includes("F2")) return "Fancy2";
  return "Odds";
}

function transformedTick(item, market) {
  const group = payloadGroup(item, market);
  const entries =
    group === "Bookmaker"
      ? bookmakerPayload(item, market)
      : ["Odds", "LineMarket"].includes(group)
        ? [oddsPayload(item, market)]
        : [fancyPayload(item, market)];
  return { group, entries };
}

function fancyDefinitionEntry(market) {
  const ballByBall =
    String(market.marketType || "").toLowerCase() === "ball-by-ball" ||
    String(market.marketId || "").toUpperCase().endsWith("-BB");
  const ballMetadata = ballByBall ? ballByBallMetadata(market.marketName) : null;
  return {
    mid: String(market.marketId),
    sid: String(market.marketId),
    nation: ballMetadata?.name || market.marketName,
    b1: null,
    l1: null,
    bs1: 0,
    ls1: 0,
    // Ball-by-Ball definitions must be visible as soon as discovery exposes the
    // next ball. They remain non-tradable/suspended until a socket price replaces
    // this placeholder. Other fancy families still wait for their first tick.
    gstatus: ballByBall ? "SUSPENDED" : "WAITING",
    rem: "",
    srno: "",
    ...(ballByBall
      ? {
          difference: null,
          d: null,
          di: null,
          ballLine: ballMetadata?.ballLine ?? null,
        }
      : {}),
    gameover: false,
    s: true,
    maxBet: numberOr(market.maxBet, 100000),
    minBet: numberOr(market.minBet, 100),
    betDelay: numberOr(market.betDelay, 0),
    matchId: numberOr(market.eventId, market.eventId),
    isActive: true,
    isShow: true,
    matchName: market.matchName ?? null,
    matchType: market.marketType ?? null,
    maxLiabilityPerMarket: 100000,
    display_message: market.displayMessage ?? null,
    rate: null,
  };
}

async function reconcileFancyDefinitions(markets) {
  const redis = await getRedisClient();
  if (!redis?.isOpen) return { events: 0, added: 0, removed: 0, changedEventIds: [] };
  const byEvent = new Map();
  for (const market of markets || []) {
    if (!market?.eventId || !market?.marketId) continue;
    const group = payloadGroup({ mid: market.marketId }, { marketname: market.marketName });
    if (["Odds", "Bookmaker"].includes(group)) continue;
    const eventId = String(market.eventId);
    if (!byEvent.has(eventId)) byEvent.set(eventId, []);
    byEvent.get(eventId).push({ market, group });
  }
  let added = 0;
  let removed = 0;
  const changedEventIds = [];
  const prefix = process.env.REDIS_TICK_KEY_PREFIX || "Data-Rs:";
  // Each event's read-modify-write runs inside withEventLock so it can never race a
  // concurrent tick write or removal for that same event (see writeTicks/removeMarkets).
  // That rules out batching all events into one mGet/MULTI round trip: a stale
  // snapshot read outside the lock is exactly what let a reconciler resurrect a
  // market a tick had just updated.
  await Promise.all(
    [...byEvent.entries()].map(([eventId, definitions]) =>
      withEventLock(eventId, async () => {
        const key = `${prefix}${eventId}`;
        let payload = eventPayloadCache.get(eventId);
        if (!payload) {
          payload = emptyEventPayload();
          const current = await redis.get(key);
          if (current) {
            try {
              payload = normalizeEventPayload(JSON.parse(current));
            } catch {
              /* replace malformed payload */
            }
          }
        }
        const discoveryTerminal = definitions.filter(
          ({ market, group }) => group === "BallByBall" && (market.gameOver || market.recalled),
        );
        // A discovery row older than a socket reopen is stale evidence and must not re-close it.
        const reopenedAt =
          discoveryTerminal.length && typeof redis.hGetAll === "function"
            ? await redis.hGetAll(terminalBallByBallAtKey(eventId))
            : {};
        const closures = {};
        for (const { market } of discoveryTerminal) {
          const marketId = String(market.marketId);
          const at = providerTimeMs(market.providerTimestamp) ?? Date.now();
          if (Number(reopenedAt[`r:${marketId}`]) >= at) continue;
          closures[marketId] = at;
        }
        const terminalMarketIds = Object.keys(closures);
        for (const marketId of terminalMarketIds) {
          marketTrace.traceChange("bb-terminal", "bb.terminal", { eventId, marketId, source: "discovery" }, "terminal", {
            group: "BallByBall",
          });
        }
        if (terminalMarketIds.length) {
          const terminalKey = terminalBallByBallKey(eventId);
          await redis.sAdd(terminalKey, terminalMarketIds);
          await redis.expire(terminalKey, EVENT_TTL_SECONDS);
          await recordBallByBallClosures(redis, eventId, closures);
        }
        const terminalBallByBallIds = await terminalBallByBallMarketIds(redis, eventId);
        let changed = false;
        for (const { market, group } of definitions) {
          const marketId = String(market.marketId);
          const index = payload[group].findIndex((entry) => entryMarketId(entry) === marketId);
          const terminalBlocked = group === "BallByBall" && terminalBallByBallIds.has(marketId);
          const active = market.isActive && !market.gameOver && !market.recalled && !terminalBlocked;
          const definitionTrace = { eventId, marketId, group, name: market.marketName ?? null };
          if (active && index < 0) {
            payload[group].push(fancyDefinitionEntry(market));
            added += 1;
            changed = true;
            marketTrace.trace("definition", { ...definitionTrace, action: "added" }, { group });
          } else if (active && index >= 0 && payload[group][index]?.gstatus === "WAITING") {
            const definition = fancyDefinitionEntry(market);
            if (JSON.stringify(withoutTickTimes([payload[group][index]])[0]) !== JSON.stringify(definition)) {
              payload[group][index] = definition;
              changed = true;
            }
          } else if (
            active &&
            index >= 0 &&
            payload[group][index]?.display_message !== (market.displayMessage ?? null)
          ) {
            payload[group][index].display_message = market.displayMessage ?? null;
            changed = true;
          } else if (!active && index >= 0) {
            payload[group].splice(index, 1);
            removed += 1;
            changed = true;
            marketTrace.trace(
              "definition",
              {
                ...definitionTrace,
                action: "removed",
                reason: market.gameOver ? "game-over" : market.recalled ? "recalled" : !market.isActive ? "inactive" : "bb-terminal-set",
              },
              { group },
            );
          } else if (!active && index < 0 && terminalBlocked && market.isActive && !market.gameOver && !market.recalled) {
            // Discovery still reports the market live, but the socket already closed it.
            marketTrace.traceThrottled("definition", { ...definitionTrace, action: "blocked" }, "bb-terminal-set", { group });
          }
          if (active && index >= 0 && supportsFancyNameRepair(marketId) &&
              isFallbackFancyName(payload[group][index].nation) && !isFallbackFancyName(market.marketName)) {
            payload[group][index].nation = market.marketName;
            changed = true;
          }
          // Discovery can repair a generic name after a live tick has already
          // replaced the placeholder. Refresh metadata without resetting prices.
          if (active && index >= 0 && group === "BallByBall") {
            const metadata = ballByBallMetadata(market.marketName);
            if (metadata.ballLine !== null &&
                (payload[group][index].ballLine !== metadata.ballLine ||
                 payload[group][index].nation !== metadata.name)) {
              payload[group][index].ballLine = metadata.ballLine;
              payload[group][index].nation = metadata.name;
              changed = true;
            }
          }
        }
        if (!changed) return;
        moveTiedMatchLast(payload);
        await redis.set(key, JSON.stringify(payload), { EX: EVENT_TTL_SECONDS });
        setBounded(eventPayloadCache, eventId, payload, CACHE_LIMIT);
        changedEventIds.push(eventId);
      }),
    ),
  );
  return { events: byEvent.size, added, removed, changedEventIds };
}

function regularDefinitionEntries(market, runners = []) {
  const marketRow = {
    eventid: market.eventId,
    sportid: market.sportId,
    marketid: market.marketId,
    marketname: market.marketName,
    mtype: market.marketType,
    matchname: market.matchName,
    opendate: market.openDate,
    inplay: market.inPlay,
    isactive: market.isActive,
    minbet: market.minBet,
    maxbet: market.maxBet,
    betDelay: market.betDelay,
    minBetRate: 1,
    maxBetRate: 500,
    displayMessage: market.displayMessage ?? null,
  };
  const itemRunners = runners.map((runner) => ({
    rid: runner.selectionId,
    na: runner.runnerName,
    s: "SUSPENDED",
    sb: "S",
    b1: null,
    l1: null,
    bs1: 0,
    ls1: 0,
  }));
  const group = payloadGroup({ mid: market.marketId }, marketRow);
  if (group === "Bookmaker") {
    const entries = bookmakerPayload(
      { eid: market.eventId, mid: market.marketId, na: market.marketName, s: "WAITING", r: itemRunners },
      marketRow,
    );
    return {
      group,
      entries: entries.length
        ? entries
        : [
            {
              mid: String(market.marketId),
              t: market.marketName,
              sid: String(market.marketId),
              nation: market.marketName,
              b1: null,
              bs1: 0,
              l1: null,
              ls1: 0,
              gstatus: "WAITING",
              rem: null,
              display_message: market.displayMessage ?? null,
              betlock: 0,
              minBet: numberOr(market.minBet),
              maxBet: numberOr(market.maxBet),
              betDelay: numberOr(market.betDelay, 0),
              minBetRate: 1,
              maxBetRate: 500,
              matchName: market.matchName ?? null,
              matchId: numberOr(market.eventId, market.eventId),
              isActive: true,
              isPause: false,
              sportId: numberOr(market.sportId, market.sportId),
            },
          ],
    };
  }
  return {
    group,
    entries: [
      oddsPayload(
        {
          eid: market.eventId,
          mid: market.marketId,
          na: market.marketName,
          s: group === "LineMarket" && status(market.status) === "SUSPENDED" ? "SUSPENDED" : "WAITING",
          ip: market.inPlay,
          r: itemRunners,
        },
        marketRow,
      ),
    ],
  };
}

async function reconcileRegularDefinitions(markets) {
  const redis = await getRedisClient();
  if (!redis?.isOpen) return { events: 0, added: 0, removed: 0, changedEventIds: [] };
  const byEvent = new Map();
  for (const market of markets || []) {
    if (!market?.eventId || !market?.marketId) continue;
    const eventId = String(market.eventId);
    if (!byEvent.has(eventId)) byEvent.set(eventId, []);
    byEvent.get(eventId).push(market);
  }
  let added = 0;
  let removed = 0;
  const changedEventIds = [];
  const prefix = process.env.REDIS_TICK_KEY_PREFIX || "Data-Rs:";
  // See reconcileFancyDefinitions: each event's read-modify-write runs inside
  // withEventLock instead of a batched mGet/MULTI so it can't race a concurrent
  // tick write or removal for that event.
  await Promise.all(
    [...byEvent.entries()].map(([eventId, definitions]) =>
      withEventLock(eventId, async () => {
        const key = `${prefix}${eventId}`;
        let payload = eventPayloadCache.get(eventId);
        if (!payload) {
          payload = emptyEventPayload();
          const current = await redis.get(key);
          if (current) {
            try {
              payload = normalizeEventPayload(JSON.parse(current));
            } catch {
              /* replace malformed payload */
            }
          }
        }
        const lineVisibility = await lineMarketVisibility(redis, eventId);
        let changed = false;
        for (const market of definitions) {
          const marketId = String(market.marketId);
          const lineMarket = market.marketType === "line-market";
          const blockedLineMarket = lineMarket && (
            lineVisibility.terminal.has(marketId) || lineVisibility.unavailable.has(marketId)
          );
          const active = market.isActive && !market.gameOver && !blockedLineMarket;
          const hint = { marketType: market.marketType };
          const lineReason = lineVisibility.terminal.has(marketId) ? "line-terminal-set" : "line-unavailable-set";
          if (!active) {
            let wasPresent = false;
            for (const group of PAYLOAD_GROUPS) {
              const filtered = payload[group].filter(
                (entry) => entryMarketId(entry) !== marketId,
              );
              if (filtered.length !== payload[group].length) {
                removed += 1;
                changed = true;
                wasPresent = true;
                payload[group] = filtered;
              }
            }
            const reason = market.gameOver ? "game-over" : !market.isActive ? "inactive" : lineReason;
            if (wasPresent) {
              marketTrace.trace("definition", { eventId, marketId, action: "removed", reason, status: market.status ?? null }, hint);
            } else if (market.isActive && !market.gameOver && blockedLineMarket) {
              marketTrace.traceThrottled("definition", { eventId, marketId, action: "blocked", status: market.status ?? null }, reason, hint);
            }
            continue;
          }
          if (payloadHasMarket(payload, market.marketId)) {
            // Replace the placeholder once runner names for this exact BM2 market are available.
            const currentEntries = payload.Bookmaker.filter((entry) => entryMarketId(entry) === marketId);
            const syntheticBookmaker2 =
              /-BM2$/i.test(marketId) &&
              currentEntries.length === 1 &&
              String(currentEntries[0]?.nation || "").toLowerCase() === "bookmaker2";
            if (syntheticBookmaker2 && (market.runners || []).length) {
              for (const groupName of PAYLOAD_GROUPS) {
                payload[groupName] = payload[groupName].filter((entry) => entryMarketId(entry) !== marketId);
              }
              const seeded = regularDefinitionEntries(market, market.runners);
              payload[seeded.group].push(...seeded.entries);
              changed = true;
            }
            for (const groupName of PAYLOAD_GROUPS) {
              for (const entry of payload[groupName]) {
                if (groupName === "LineMarket" && entryMarketId(entry) === marketId &&
                    status(market.status) === "SUSPENDED") {
                  if (entry.status !== "SUSPENDED") {
                    entry.status = "SUSPENDED";
                    changed = true;
                  }
                  for (const runner of entry.runners || []) {
                    if (runner.status !== "SUSPENDED") {
                      runner.status = "SUSPENDED";
                      changed = true;
                    }
                  }
                }
                if (
                  entryMarketId(entry) === marketId &&
                  entry.display_message !== (market.displayMessage ?? null)
                ) {
                  entry.display_message = market.displayMessage ?? null;
                  changed = true;
                }
              }
            }
            continue;
          }
          const { group, entries } = regularDefinitionEntries(market, market.runners || []);
          payload[group].push(...entries);
          added += 1;
          changed = true;
          marketTrace.trace(
            "definition",
            { eventId, marketId, group, action: "added", runners: (market.runners || []).length, status: market.status ?? null },
            hint,
          );
        }
        if (!changed) return;
        moveTiedMatchLast(payload);
        await redis.set(key, JSON.stringify(payload), { EX: EVENT_TTL_SECONDS });
        setBounded(eventPayloadCache, eventId, payload, CACHE_LIMIT);
        changedEventIds.push(eventId);
      }),
    ),
  );
  return { events: byEvent.size, added, removed, changedEventIds };
}

function entryMarketId(entry) {
  return String(entry.marketId ?? entry.mid ?? "");
}

function isFullySuspendedToss(group, item, market = {}) {
  if (group !== "Bookmaker") return false;
  const marketName = String(market.marketname ?? item.na ?? "")
    .trim()
    .toLowerCase();
  if (marketName !== "toss") return false;
  if (booleanOr(market.isactive ?? market.isActive, true) === false) return true;
  const runners = Array.isArray(item.r) ? item.r : [];
  return (
    runners.length > 0 &&
    runners.every((runner) =>
      ["S", "SUSPENDED"].includes(String(runner?.sb ?? runner?.s ?? runner?.status ?? "").toUpperCase()),
    )
  );
}

function shouldRemoveFromPayload(group, item, market) {
  if (isFullySuspendedToss(group, item, market)) return true;
  if (group === "Bookmaker") return booleanOr(item.go, false);
  if (group === "Odds") return false;
  if (group === "BallByBall") return terminalBallByBallTick(item) || !booleanOr(item.s, true);
  return booleanOr(item.go, false) || !booleanOr(item.s, true);
}

// Why a tick left a market out of the payload; mirrors shouldRemoveFromPayload and the terminal
// / unavailable set checks in writeEventTicks. Used only for the market trace.
function hiddenReason(group, item, market, { blockedBallByBall, blockedLineMarket, lineTerminal }) {
  if (isFullySuspendedToss(group, item, market)) return "suspended-toss";
  if (booleanOr(item.go, false)) return "go";
  if (group === "BallByBall" && booleanOr(item.rt, false)) return "rt";
  if (group === "BallByBall" && abandoned(item)) return "abandoned";
  if (!booleanOr(item.s, true)) return "s-false";
  if (blockedBallByBall) return "bb-terminal-set";
  if (blockedLineMarket) return lineTerminal ? "line-terminal-set" : "line-unavailable-set";
  return "unknown";
}

function traceHint(group, market) {
  return { group, marketType: market?.mtype ?? market?.markettype ?? market?.marketType };
}

async function loadRunnerNames(marketId) {
  const normalized = String(marketId);
  if (runnerNameCache.has(normalized)) return runnerNameCache.get(normalized);
  if (runnerNameLoads.has(normalized)) return runnerNameLoads.get(normalized);
  if (runnerNameMisses.get(normalized) > Date.now()) return new Map();
  // Every Odds tick asks for its market's names, so a miss is remembered for a while instead of
  // costing a database query and a provider request per tick.
  const noteMiss = () => setBounded(runnerNameMisses, normalized, Date.now() + RUNNER_NAME_MISS_MS, CACHE_LIMIT);
  const loading = getSourcePool()
    .query(
      `SELECT selectionid,runner_name FROM t_selectionid
        WHERE marketid = ? AND runner_name IS NOT NULL AND runner_name <> '' ORDER BY id ASC`,
      [normalized],
    )
    .then(([rows]) => new Map(
      rows.map((runner) => [String(runner.selectionid), runner.runner_name]),
    ))
    .catch((error) => {
      logger.warn("[Redis] stored runner metadata lookup failed", {
        marketId: normalized,
        error: error.message,
      });
      return new Map();
    })
    .then((storedNames) => storedNames.size ? storedNames : provider.runners(normalized, { source: "runner-names" }).then((response) => {
      const rows = Array.isArray(response?.data) ? response.data : Array.isArray(response) ? response : [];
      return new Map(
        rows
          .map((runner) => [
            String(runner?.runnerId ?? runner?.selectionId ?? runner?.id),
            runner?.name ?? runner?.nation ?? null,
          ])
          .filter(([selectionId, name]) => selectionId && name),
      );
    }))
    .then((names) => {
      // An empty response is not cached as the names: the provider may expose prices before
      // its runner metadata endpoint is ready, so a tick after the miss window retries.
      if (names.size) {
        setBounded(runnerNameCache, normalized, names, CACHE_LIMIT);
        runnerNameMisses.delete(normalized);
      } else {
        noteMiss();
      }
      return names;
    })
    .catch((error) => {
      logger.warn("[Redis] runner metadata lookup failed", { marketId: normalized, error: error.message });
      noteMiss();
      return new Map();
    })
    .finally(() => runnerNameLoads.delete(normalized));
  runnerNameLoads.set(normalized, loading);
  return loading;
}

async function primeRunnerNames(marketIds) {
  await Promise.allSettled((marketIds || []).map((marketId) => loadRunnerNames(marketId)));
}

function preserveRunnerNames(entries, previousEntries) {
  const previous = new Map(
    (previousEntries || []).flatMap((entry) =>
      (entry.runners || []).map((runner) => [String(runner.selectionId), runner.name]),
    ),
  );
  for (const entry of entries) {
    for (const runner of entry.runners || []) {
      if (!runner.name) runner.name = previous.get(String(runner.selectionId)) ?? null;
    }
  }
}

function preserveLineLiquidity(entries, previousEntries) {
  const previousRunners = new Map((previousEntries || []).flatMap((entry) =>
    (entry.runners || []).map((runner) => [String(runner.selectionId), runner])
  ));
  for (const entry of entries) {
    for (const runner of entry.runners || []) {
      const previous = previousRunners.get(String(runner.selectionId));
      if (!previous) continue;
      for (const side of ["availableToBack", "availableToLay"]) {
        const previousPrices = previous.ex?.[side] || [];
        const previousByPrice = new Map(previousPrices.map((price) => [Number(price.price), price]));
        for (const [index, price] of (runner.ex?.[side] || []).entries()) {
          const prior = previousByPrice.get(Number(price.price));
          const levelPrior = previousPrices[index];
          if (Number(price.size) <= 0) {
            if (Number(prior?.size) > 0) price.size = prior.size;
            else if (Number(levelPrior?.size) > 0) price.size = levelPrior.size;
          }
        }
      }
    }
  }
}

async function writeMarketSettings(item) {
  const marketId = String(item?.mid ?? "");
  const eventId = String(item?.eid ?? "");
  const limits = providerLimits(item?.settings);
  if (!validMarketIdentifier(marketId) || !/^\d+$/.test(eventId) || !Object.keys(limits).length) return null;
  return withEventLock(eventId, async () => {
    const connection = await getSourcePool().getConnection();
    let matchOdds = false;
    let written = false;
    try {
      await connection.beginTransaction();
      const [targets] = await connection.query(
        `SELECT marketid,marketname,maxbet FROM t_market WHERE marketid=? AND eventid=?
         UNION ALL
         SELECT fancyid AS marketid,NULL AS marketname,maxbet FROM t_matchfancy WHERE fancyid=? AND eventid=?`,
        [marketId, eventId, marketId, eventId],
      );
      if (!targets.length) {
        const error = new Error(`Market settings target not found for market ${marketId}, event ${eventId}`);
        error.code = "MARKET_SETTINGS_TARGET_MISSING";
        throw error;
      }
      matchOdds = targets.some((target) => isMirrorMatchOdds(target.marketname, marketId));
      // A floored Match Odds differs from the provider's value forever; the poll must not rewrite it.
      written = targets.some(
        (target) => Number(target.maxbet) !== storedMaxBet(target.marketname, marketId, limits.providerMaxBet),
      );
      if (written) {
        const rows = [{ marketId, eventId, ...limits }];
        await persistLimits(connection, rows);
        await persistLimits(connection, rows, true);
      }
      await connection.commit();
    } catch (error) {
      await connection.rollback();
      throw error;
    } finally {
      connection.release();
    }
    invalidateMarkets([marketId]);
    const maxBet = matchOdds ? Math.max(limits.providerMaxBet, MIRROR_MIN_MAX_BET) : limits.providerMaxBet;
    // Other teams' caches: a failure there is logged and never fails this write or its retries.
    if (matchOdds && written) void top6060Cache.floorMatchOddsEverywhere(eventId, marketId, limits.providerMaxBet);
    const redis = await getRedisClient();
    if (!redis?.isOpen) throw new Error("Redis unavailable while publishing market settings");
    const key = `${process.env.REDIS_TICK_KEY_PREFIX || "Data-Rs:"}${eventId}`;
    const current = eventPayloadCache.get(eventId) || JSON.parse((await redis.get(key)) || "null");
    // No snapshot to patch: the committed DB row is the source a later snapshot reads maxBet from.
    if (!current) return written ? { eventId, payload: null, published: false } : null;
    const payload = normalizeEventPayload(structuredClone(current));
    let changed = false;
    for (const group of PAYLOAD_GROUPS) {
      for (const entry of payload[group]) {
        if (entryMarketId(entry) !== marketId) continue;
        if (entry.maxBet !== maxBet) {
          entry.maxBet = maxBet;
          changed = true;
        }
      }
    }
    if (!changed) return written ? { eventId, payload: null, published: false } : null;
    await redis.set(key, JSON.stringify(payload), { EX: EVENT_TTL_SECONDS });
    setBounded(eventPayloadCache, eventId, payload, CACHE_LIMIT);
    return { eventId, payload, published: true };
  });
}

// Frontend-visible timing of the tick that last changed a market: `providerTs` is the vendor's
// tick time, `receivedAt` when this service received it. Neither counts as a market change.
const TICK_TIME_FIELDS = ["providerTs", "receivedAt"];

function withoutTickTimes(entries) {
  return entries.map((entry) => {
    const copy = { ...entry };
    for (const field of TICK_TIME_FIELDS) delete copy[field];
    return copy;
  });
}

function isoTime(ms) {
  return Number.isFinite(ms) ? new Date(ms).toISOString() : null;
}

// A tick received more than TICK_LATE_SUSPEND_MS after the vendor's tick time carries stale
// prices, so its market is shown SUSPENDED until an on-time tick reopens it. 0 disables.
function isLateTick(item, receivedAtMs) {
  const limitMs = integer("TICK_LATE_SUSPEND_MS", 10000, { min: 0 });
  const providerMs = providerTimeMs(item.t);
  return limitMs > 0 && providerMs != null && receivedAtMs - providerMs > limitMs;
}

// Marks one market's payload entries SUSPENDED; returns whether anything changed. A finished
// (CLOSED, such as a settled Match Odds) or not-yet-priced (WAITING) market keeps its state.
function suspendEntries(entries) {
  const state = (entry) => String(entry.gstatus ?? entry.status ?? "").toUpperCase();
  if (!entries.length || entries.some((entry) => ["CLOSED", "WAITING"].includes(state(entry)))) return false;
  let changed = false;
  for (const entry of entries) {
    if ("gstatus" in entry) {
      if (entry.gstatus !== "SUSPENDED") changed = true;
      entry.gstatus = "SUSPENDED";
      continue;
    }
    if (entry.status !== "SUSPENDED") changed = true;
    entry.status = "SUSPENDED";
    for (const runner of entry.runners || []) {
      if (runner.status !== "SUSPENDED") changed = true;
      runner.status = "SUSPENDED";
    }
  }
  return changed;
}

function suspendLateTick(item, entries) {
  return !booleanOr(item.go, false) && suspendEntries(entries);
}

async function loadEventPayload(redis, eventId, key) {
  const cached = eventPayloadCache.get(eventId);
  if (cached) return cached;
  const current = await redis.get(key);
  if (current) {
    try {
      const parsed = JSON.parse(current);
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) return normalizeEventPayload(parsed);
    } catch {
      /* Replace malformed legacy data with a valid event payload. */
    }
  }
  return emptyEventPayload();
}

// Writes the event payload and its active-match projection together.
async function persistEventPayload(redis, eventId, key, payload) {
  const serialized = JSON.stringify(payload);
  const event = publicEventMetadata.get(eventId);
  const transaction = redis.multi().set(key, serialized, { EX: EVENT_TTL_SECONDS });
  if (event) {
    const entry = activeMatchProjection(event, payload);
    if (entry) transaction.hSet(activeMatchKey(event.sportId), eventId, JSON.stringify(entry));
    else transaction.hDel(activeMatchKey(event.sportId), eventId);
    transaction.expire(activeMatchKey(event.sportId), ACTIVE_MATCH_TTL_SECONDS);
  }
  await transaction.exec();
  return serialized;
}

function silenceSuspendGroups() {
  return new Set(
    String(process.env.TICK_SILENCE_SUSPEND_GROUPS ?? "Odds,Bookmaker")
      .split(",")
      .map((group) => group.trim())
      .filter((group) => PAYLOAD_GROUPS.includes(group)),
  );
}

// Suspends the given markets (already silent past TICK_SILENCE_SUSPEND_MS) in in-play events,
// one write per event. Returns the changed payloads for publishing and the markets checked.
// Pre-match markets can legitimately go quiet, so they are left alone (and not reported as
// checked, so they are looked at again once in play). The next tick reopens a suspended market.
async function suspendSilentMarkets(marketIds) {
  const none = { updates: [], checked: [] };
  const groups = silenceSuspendGroups();
  if (!groups.size || !marketIds?.length) return none;
  const redis = await getRedisClient();
  if (!redis?.isOpen) return none;
  const markets = await findMarkets(marketIds);
  const byEvent = new Map();
  for (const [marketId, market] of markets) {
    const eventId = String(market?.eventid ?? "");
    if (!eventId || publicEventMetadata.get(eventId)?.inPlay !== true) continue;
    if (!byEvent.has(eventId)) byEvent.set(eventId, new Set());
    byEvent.get(eventId).add(marketId);
  }
  const prefix = process.env.REDIS_TICK_KEY_PREFIX || "Data-Rs:";
  const updates = [];
  for (const [eventId, ids] of byEvent) {
    const update = await withEventLock(eventId, async () => {
      const key = `${prefix}${eventId}`;
      const payload = await loadEventPayload(redis, eventId, key);
      const suspended = [];
      for (const group of groups) {
        for (const marketId of ids) {
          const entries = payload[group].filter((entry) => entryMarketId(entry) === marketId);
          if (suspendEntries(entries)) suspended.push({ marketId, group });
        }
      }
      if (!suspended.length) return null;
      await persistEventPayload(redis, eventId, key, payload);
      setBounded(eventPayloadCache, eventId, payload, CACHE_LIMIT);
      for (const { marketId, group } of suspended) {
        marketTrace.trace("tick.silent", { eventId, marketId, group, lastTickAt: isoTime(lastTickAt.get(marketId)) }, { group });
      }
      return { eventId, payload, marketIds: suspended.map(({ marketId }) => marketId) };
    });
    if (update) updates.push(update);
  }
  return { updates, checked: [...byEvent.values()].flatMap((ids) => [...ids]) };
}

function getLastTickMs(marketId) {
  return lastTickAt.get(String(marketId)) ?? null;
}

function writeTicks(items, { receivedAtMs = Date.now() } = {}) {
  const first = (items || []).find((item) => item && typeof item === "object" && item.eid && item.mid);
  if (!first) return Promise.resolve({ payload: false, accepted: [], rejected: [] });
  // Include metadata reads in the lock so a tick cannot restore old bet limits.
  return withEventLock(String(first.eid), () => writeEventTicks(items, receivedAtMs));
}

async function writeEventTicks(items, receivedAtMs = Date.now()) {
  const candidates = (items || []).filter((item) => item && typeof item === "object" && item.eid && item.mid);
  if (!candidates.length) return { payload: false, accepted: [], rejected: candidates };
  const redis = await getRedisClient();
  if (!redis?.isOpen) return { payload: false, accepted: [], rejected: candidates };
  const eventId = String(candidates[0].eid);
  const sameEvent = candidates.filter((item) => String(item.eid) === eventId);
  const rejected = candidates.filter((item) => String(item.eid) !== eventId);
  const markets = await findMarkets(sameEvent.map((item) => item.mid));
  const marketRows = sameEvent.map((item) => ({ item, market: markets.get(String(item.mid)) || null }));
  const acceptedRows = marketRows.filter(({ item, market }) => {
    if (!market) return false;
    if (booleanOr(market.isactive ?? market.isActive, false) !== false) return true;
    return isFullySuspendedToss(payloadGroup(item, market), item, market);
  });
  const acceptedItems = new Set(acceptedRows.map(({ item }) => item));
  rejected.push(...marketRows.filter(({ item }) => !acceptedItems.has(item)).map(({ item }) => item));
  for (const { item, market } of marketRows) {
    if (acceptedItems.has(item)) continue;
    marketTrace.traceThrottled(
      "tick.rejected",
      { eventId, marketId: item.mid, s: item.s ?? null, go: item.go ?? null, res: item.res ?? null },
      market ? "inactive-in-db" : "no-db-row",
      traceHint(market ? payloadGroup(item, market) : null, market),
    );
  }
  if (!acceptedRows.length) return { payload: false, accepted: [], rejected };
  const key = `${process.env.REDIS_TICK_KEY_PREFIX || "Data-Rs:"}${eventId}`;
  const newlyTerminalBallByBallIds = acceptedRows
    .filter(({ item, market }) => payloadGroup(item, market) === "BallByBall" && terminalBallByBallTick(item))
    .map(({ item }) => String(item.mid));
  for (const marketId of newlyTerminalBallByBallIds) {
    const item = acceptedRows.find((row) => String(row.item.mid) === marketId).item;
    marketTrace.traceChange(
      "bb-terminal",
      "bb.terminal",
      { eventId, marketId, source: "tick", s: item.s ?? null, go: item.go ?? null, rt: item.rt ?? null, res: item.res ?? null },
      "terminal",
      { group: "BallByBall" },
    );
  }
  if (newlyTerminalBallByBallIds.length) {
    const terminalKey = terminalBallByBallKey(eventId);
    await redis.sAdd(terminalKey, newlyTerminalBallByBallIds);
    await redis.expire(terminalKey, EVENT_TTL_SECONDS);
    const closures = {};
    for (const { item } of acceptedRows) {
      const marketId = String(item.mid);
      if (newlyTerminalBallByBallIds.includes(marketId)) closures[marketId] = providerTimeMs(item.t) ?? Date.now();
    }
    await recordBallByBallClosures(redis, eventId, closures);
  }
  const terminalBallByBallIds = await terminalBallByBallMarketIds(redis, eventId);
  await reopenBallByBallMarkets(redis, eventId, acceptedRows, terminalBallByBallIds);
  const lineRows = acceptedRows.filter(({ item, market }) => payloadGroup(item, market) === "LineMarket");
  const newlyTerminalLineIds = lineRows
    .filter(({ item }) => booleanOr(item.go, false))
    .map(({ item }) => String(item.mid));
  const newlyUnavailableLineIds = lineRows
    .filter(({ item }) => explicitActivity(item.s) === false)
    .map(({ item }) => String(item.mid));
  const suspensions = await trackLineSuspensions(redis, eventId, lineRows);
  newlyUnavailableLineIds.push(...suspensions.hide.map(({ marketId }) => marketId));
  for (const { marketId, suspendedForMs } of suspensions.hide) {
    marketTrace.traceChange(
      "line-set",
      "line.set",
      { eventId, marketId, set: "unavailable", reason: "suspended-too-long", suspendedForMs },
      "unavailable",
      { group: "LineMarket" },
    );
  }
  const newlyAvailableLineIds = lineRows
    .filter(({ item }) => (explicitActivity(item.s) === true || textStatus(item.s) === "OPEN") && !booleanOr(item.go, false))
    .map(({ item }) => String(item.mid));
  for (const { item } of lineRows) {
    const activity = textStatus(item.s) === "OPEN" ? true : explicitActivity(item.s);
    const membership = booleanOr(item.go, false) ? "terminal" : activity === null ? null : activity ? "available" : "unavailable";
    if (!membership) continue;
    marketTrace.traceChange(
      "line-set",
      "line.set",
      { eventId, marketId: item.mid, set: membership, s: item.s ?? null, go: item.go ?? null, res: item.res ?? null },
      membership,
      { group: "LineMarket" },
    );
  }
  if (newlyTerminalLineIds.length) {
    await redis.sAdd(terminalLineMarketKey(eventId), newlyTerminalLineIds);
    await redis.expire(terminalLineMarketKey(eventId), EVENT_TTL_SECONDS);
  }
  if (newlyUnavailableLineIds.length) {
    await redis.sAdd(unavailableLineMarketKey(eventId), newlyUnavailableLineIds);
    await redis.expire(unavailableLineMarketKey(eventId), EVENT_TTL_SECONDS);
  }
  if (newlyAvailableLineIds.length && typeof redis.sRem === "function") {
    await redis.sRem(unavailableLineMarketKey(eventId), newlyAvailableLineIds);
  }
  const lineVisibility = await lineMarketVisibility(redis, eventId);
  await Promise.allSettled(
    acceptedRows
      .filter(({ item, market }) => payloadGroup(item, market) === "Odds")
      .map(({ item }) => loadRunnerNames(item.mid)),
  );
  const lateSuspended = [];
  const { payload, changed, serialized } = await (async () => {
    const payload = await loadEventPayload(redis, eventId, key);
    let changed = false;
    for (const { item, market } of acceptedRows) {
      const { group, entries } = transformedTick(item, market);
      closedFancies.noteTick(item, group);
      const marketId = String(item.mid);
      const previousEntries = payload[group].filter((entry) => entryMarketId(entry) === marketId);
      // Detect whether this market's entries were sitting in a different group before
      // (grouping can change as discovery metadata improves), which is itself a change.
      const movedFromOtherGroup = PAYLOAD_GROUPS.some(
        (payloadGroupName) =>
          payloadGroupName !== group &&
          payload[payloadGroupName].some((entry) => entryMarketId(entry) === marketId),
      );
      if (["Odds", "LineMarket"].includes(group)) preserveRunnerNames(entries, previousEntries);
      if (group === "LineMarket") preserveLineLiquidity(entries, previousEntries);
      if (group === "LineMarket" && !hasLineStatus(item)) preserveLineStatus(entries, previousEntries);
      // A settled Match Odds stays settled until a tick states a status again: the vendor's
      // resubscribe snapshot carries none and would otherwise reopen it with ACTIVE runners.
      if (group === "Odds" && !hasLineStatus(item) && previousEntries.some(isSettledMatchOdds)) {
        preserveLineStatus(entries, previousEntries);
      }
      if (isLateTick(item, receivedAtMs) && suspendLateTick(item, entries)) {
        const lateMs = receivedAtMs - providerTimeMs(item.t);
        lateSuspended.push({ marketId, group, lateMs });
        marketTrace.traceThrottled(
          "tick.late",
          { eventId, marketId, group, providerTs: item.t ?? null, lateMs },
          "late",
          traceHint(group, market),
        );
      }
      const removeFromPayload = shouldRemoveFromPayload(group, item, market);
      const blockedBallByBall = group === "BallByBall" && terminalBallByBallIds.has(marketId) && !removeFromPayload;
      const blockedLineMarket = group === "LineMarket" && (
        lineVisibility.terminal.has(marketId) || lineVisibility.unavailable.has(marketId)
      );
      const newEntries = removeFromPayload || blockedBallByBall || blockedLineMarket ? [] : entries;
      const hint = traceHint(group, market);
      if (marketTrace.kindOf(marketId, hint)) {
        const state = marketTrace.tickState(item);
        marketTrace.traceChange(
          "tick",
          "tick.state",
          { eventId, marketId, group, name: item.na ?? null, providerTs: item.t ?? null, ...state, prices: marketTrace.tickPrices(item) },
          state,
          hint,
        );
        const wasVisible = previousEntries.length > 0 || movedFromOtherGroup;
        const reason = newEntries.length
          ? "tick"
          : hiddenReason(group, item, market, {
              blockedBallByBall,
              blockedLineMarket,
              lineTerminal: lineVisibility.terminal.has(marketId),
            });
        if (wasVisible !== newEntries.length > 0) {
          marketTrace.trace(
            "visibility",
            {
              eventId,
              marketId,
              group,
              visibility: newEntries.length ? "shown" : "hidden",
              reason,
              frontendStatus: newEntries[0]?.gstatus ?? newEntries[0]?.status ?? null,
              s: item.s ?? null,
              go: item.go ?? null,
            },
            hint,
          );
        } else if (!newEntries.length && !removeFromPayload && (blockedBallByBall || blockedLineMarket)) {
          // The tick itself looks live but a terminal/unavailable marker keeps it hidden.
          marketTrace.traceThrottled("tick.blocked", { eventId, marketId, group, s: item.s ?? null, go: item.go ?? null }, reason, hint);
        }
      }
      const marketChanged =
        movedFromOtherGroup ||
        previousEntries.length !== newEntries.length ||
        JSON.stringify(withoutTickTimes(previousEntries)) !== JSON.stringify(newEntries);
      if (!marketChanged) continue;
      changed = true;
      const providerTs = isoTime(providerTimeMs(item.t));
      const receivedAt = isoTime(receivedAtMs);
      for (const entry of newEntries) Object.assign(entry, { providerTs, receivedAt });
      // A market can change grouping as discovery metadata improves; keep exactly one copy.
      for (const payloadGroupName of PAYLOAD_GROUPS) {
        payload[payloadGroupName] = payload[payloadGroupName].filter(
          (entry) => entryMarketId(entry) !== marketId,
        );
      }
      if (newEntries.length) payload[group].push(...newEntries);
    }
    moveTiedMatchLast(payload);
    const serialized = changed ? await persistEventPayload(redis, eventId, key, payload) : null;
    setBounded(eventPayloadCache, eventId, payload, CACHE_LIMIT);
    return { payload, changed, serialized };
  })();
  for (const { item } of acceptedRows) recordTickActivity(`${key}:${item.mid}`, item.eid, item.mid);
  return {
    payload,
    accepted: acceptedRows.map(({ item }) => item),
    rejected,
    changed,
    persistedBytes: changed ? Buffer.byteLength(serialized) : 0,
    lateSuspended,
  };
}

async function writeTick(item) {
  const result = await writeTicks([item]);
  return result.payload;
}

function invalidateMarkets(marketIds) {
  for (const marketId of marketIds || []) marketCache.delete(String(marketId));
}

function recordTickActivity(key, eventId, marketId) {
  setBounded(lastTickAt, String(marketId), Date.now(), CACHE_LIMIT);
  const previous = tickActivity.get(key);
  setBounded(
    tickActivity,
    key,
    {
      eventId: String(eventId),
      marketId: String(marketId),
      lastUpdatedAt: new Date().toISOString(),
      tickCount: (previous?.tickCount || 0) + 1,
    },
    CACHE_LIMIT,
  );
}

function parseTickKey(key) {
  const prefix = process.env.REDIS_TICK_KEY_PREFIX || "Data-Rs:";
  if (!key.startsWith(prefix)) return null;
  const value = key.slice(prefix.length);
  const separator = value.indexOf(":");
  return separator < 0
    ? { eventId: value, marketId: null }
    : { eventId: value.slice(0, separator), marketId: value.slice(separator + 1) };
}

function payloadHasMarket(payload, marketId) {
  return PAYLOAD_GROUPS.some(
    (group) =>
      Array.isArray(payload?.[group]) &&
      payload[group].some((entry) => entryMarketId(entry) === String(marketId)),
  );
}

async function inspectTicks({ eventId, marketId, limit = 250, includePayload = false } = {}) {
  const redis = await getRedisReadClient();
  if (!redis?.isOpen) return { connected: false, scanned: 0, truncated: false, items: [] };
  const prefix = process.env.REDIS_TICK_KEY_PREFIX || "Data-Rs:";
  const boundedLimit = Math.max(1, Math.min(500, Number(limit) || 250));
  const pattern = eventId ? `${prefix}${eventId}*` : `${prefix}*`;
  let cursor = "0";
  const keys = [];
  do {
    const result = await redis.scan(cursor, { MATCH: pattern, COUNT: 200 });
    cursor = String(result.cursor);
    keys.push(...result.keys.slice(0, boundedLimit - keys.length));
  } while (cursor !== "0" && keys.length < boundedLimit);
  const values = keys.length ? await redis.mGet(keys) : [];
  const items = [];
  for (let index = 0; index < keys.length; index += 1) {
    const key = keys[index];
    const parsedKey = parseTickKey(key);
    const eventActivity = [...tickActivity.values()].filter((entry) => entry.eventId === parsedKey.eventId);
    const activity = eventActivity.sort((left, right) =>
      String(right.lastUpdatedAt).localeCompare(String(left.lastUpdatedAt)),
    )[0];
    let payload = null;
    try {
      payload = values[index] ? JSON.parse(values[index]) : null;
    } catch {
      payload = values[index];
    }
    if (marketId && parsedKey.marketId !== String(marketId) && !payloadHasMarket(payload, marketId)) continue;
    items.push({
      key,
      ...parsedKey,
      ttl: await redis.ttl(key),
      lastUpdatedAt: activity?.lastUpdatedAt || null,
      tickCount: eventActivity.reduce((total, entry) => total + entry.tickCount, 0) || null,
      payload: includePayload ? payload : null,
    });
  }
  return { connected: true, scanned: items.length, truncated: cursor !== "0", items };
}

function getTickActivity(marketId) {
  const entries = [...tickActivity.values()].filter(
    (item) => !marketId || item.marketId === String(marketId),
  );
  return (
    entries.sort((left, right) => String(right.lastUpdatedAt).localeCompare(String(left.lastUpdatedAt)))[0] ||
    null
  );
}

function clearTickActivity(marketIds) {
  const ids = new Set((marketIds || []).map(String));
  if (!ids.size) return;
  for (const [key, activity] of tickActivity) {
    if (ids.has(activity.marketId)) tickActivity.delete(key);
  }
  for (const id of ids) lastTickAt.delete(id);
}

async function getEventSnapshot(eventId) {
  const redis = await getRedisReadClient();
  if (!redis?.isOpen) return emptyEventPayload();
  const key = `${process.env.REDIS_TICK_KEY_PREFIX || "Data-Rs:"}${eventId}`;
  const value = await redis.get(key);
  if (!value) return emptyEventPayload();
  try {
    return frontendEventPayload(JSON.parse(value));
  } catch {
    return emptyEventPayload();
  }
}

async function getEventSnapshots(eventIds, timings) {
  const clientStartedAt = process.hrtime.bigint();
  const redis = await getRedisReadClient();
  recordDuration(timings, "snapshotRedisClientMs", clientStartedAt);
  const ids = [...new Set((eventIds || []).map(String).filter(Boolean))];
  const snapshots = new Map();
  if (!redis?.isOpen || !ids.length) return snapshots;
  const prefix = process.env.REDIS_TICK_KEY_PREFIX || "Data-Rs:";
  const commandStartedAt = process.hrtime.bigint();
  const values = await redis.mGet(ids.map((eventId) => `${prefix}${eventId}`));
  recordDuration(timings, "redisSnapshotsCommandMs", commandStartedAt);
  const parseStartedAt = process.hrtime.bigint();
  ids.forEach((eventId, index) => {
    try {
      snapshots.set(eventId, values[index] ? frontendEventPayload(JSON.parse(values[index])) : null);
    } catch {
      snapshots.set(eventId, null);
    }
  });
  recordDuration(timings, "snapshotsParseMs", parseStartedAt);
  return snapshots;
}

// Frontend-visible payloads for many events, preferring this process's write-through cache so
// frequent pollers do not re-read and re-parse every snapshot from Redis.
async function getFrontendEventPayloads(eventIds) {
  const ids = [...new Set((eventIds || []).map(String).filter(Boolean))];
  const payloads = new Map();
  const missing = [];
  for (const eventId of ids) {
    const cached = eventPayloadCache.get(eventId);
    if (cached) payloads.set(eventId, frontendEventPayload(cached));
    else missing.push(eventId);
  }
  if (!missing.length) return payloads;
  const redis = await getRedisReadClient();
  if (!redis?.isOpen) return payloads;
  const prefix = process.env.REDIS_TICK_KEY_PREFIX || "Data-Rs:";
  const values = await redis.mGet(missing.map((eventId) => `${prefix}${eventId}`));
  missing.forEach((eventId, index) => {
    if (!values[index]) return;
    try {
      payloads.set(eventId, frontendEventPayload(JSON.parse(values[index])));
    } catch {
      // A malformed snapshot is skipped; the next write replaces it.
    }
  });
  return payloads;
}

async function removeMarkets(eventId, marketIds) {
  const normalizedIds = [...new Set((marketIds || []).map((id) => String(id)))];
  const redis = await getRedisClient();
  if (!redis?.isOpen || !normalizedIds.length) return new Set();
  const eventKey = String(eventId);
  return withEventLock(eventKey, async () => {
    const key = `${process.env.REDIS_TICK_KEY_PREFIX || "Data-Rs:"}${eventKey}`;
    let payload = eventPayloadCache.get(eventKey);
    if (!payload) {
      const value = await redis.get(key);
      if (!value) return new Set();
      try {
        payload = JSON.parse(value);
      } catch {
        return new Set();
      }
    }
    const idSet = new Set(normalizedIds);
    const removedIds = new Set();
    for (const group of PAYLOAD_GROUPS) {
      if (!Array.isArray(payload[group])) payload[group] = [];
      const filtered = [];
      for (const entry of payload[group]) {
        const entryId = entryMarketId(entry);
        if (idSet.has(entryId)) removedIds.add(entryId);
        else filtered.push(entry);
      }
      payload[group] = filtered;
    }
    if (!removedIds.size) return removedIds;
    await redis.set(key, JSON.stringify(payload), { EX: EVENT_TTL_SECONDS });
    setBounded(eventPayloadCache, eventKey, payload, CACHE_LIMIT);
    return removedIds;
  });
}

async function removeMarket(eventId, marketId) {
  const removedIds = await removeMarkets(eventId, [marketId]);
  return removedIds.size > 0;
}

async function removeEvent(eventId, reason = "unspecified") {
  const redis = await getRedisClient();
  if (!redis?.isOpen) return false;
  const eventKey = String(eventId);
  return withEventLock(eventKey, async () => {
    const keys = [
      `${process.env.REDIS_TICK_KEY_PREFIX || "Data-Rs:"}${eventKey}`,
      `${process.env.REDIS_SCORE_KEY_PREFIX || "Score-Rs:"}${eventKey}`,
      terminalBallByBallKey(eventKey),
      terminalBallByBallAtKey(eventKey),
      terminalLineMarketKey(eventKey),
      unavailableLineMarketKey(eventKey),
      suspendedLineMarketKey(eventKey),
    ];
    const event = publicEventMetadata.get(eventKey);
    const transaction = redis.multi().del(keys);
    if (event) transaction.hDel(activeMatchKey(event.sportId), eventKey);
    const replies = await transaction.exec();
    publicEventMetadata.delete(eventKey);
    eventPayloadCache.delete(eventKey);
    if ((replies || []).some((reply) => Number(reply) > 0)) {
      audit("redis.removed", eventKey, { reason, sportId: event?.sportId ?? null });
    }
    return true;
  });
}

async function closeRedis() {
  const current = client?.isOpen ? client : null;
  const currentRead = readClient?.isOpen ? readClient : null;
  client = undefined;
  readClient = undefined;
  await Promise.allSettled([current?.quit(), currentRead?.quit()].filter(Boolean));
}

function getRedisStatus() {
  return {
    configured: Boolean(redisUrl()),
    connected: Boolean(client?.isOpen),
    readConnected: Boolean(readClient?.isOpen),
    activityCount: tickActivity.size,
  };
}

module.exports = {
  getRedisClient,
  getRedisReadClient,
  writeTick,
  writeTicks,
  suspendSilentMarkets,
  getLastTickMs,
  writeMarketSettings,
  writeScore,
  getScore,
  writeEvents,
  getEvents,
  getActiveMatches,
  writeDiscoveryEvents,
  getDiscoveryEvents,
  removeEventsFromMetadata,
  removeMarket,
  removeMarkets,
  removeEvent,
  getEventSnapshot,
  getEventSnapshots,
  getFrontendEventPayloads,
  blockedLineMarketIds,
  inspectTicks,
  getTickActivity,
  clearTickActivity,
  getRedisStatus,
  closeRedis,
  bookmakerPayload,
  oddsPayload,
  fancyPayload,
  ballByBallMetadata,
  payloadGroup,
  runnerPrices,
  transformedTick,
  emptyEventPayload,
  loadRunnerNames,
  primeRunnerNames,
  preserveRunnerNames,
  preserveLineLiquidity,
  shouldRemoveFromPayload,
  isFullySuspendedToss,
  moveTiedMatchLast,
  fancyDefinitionEntry,
  reconcileFancyDefinitions,
  regularDefinitionEntries,
  reconcileRegularDefinitions,
  normalizeEventPayload,
  frontendEventPayload,
  hasAuthoritativeOddsName,
  validMarketIdentifier,
  findMarkets,
  invalidateMarkets,
  __testing__: {
    reconcileActiveMatchProjection,
    setRedisClient(fakeClient) {
      client = fakeClient;
      readClient = fakeClient;
    },
    primeMarketCache(entries) {
      for (const [id, market] of entries) marketCache.set(String(id), market);
    },
    primeEventMetadata(events) {
      for (const event of events) publicEventMetadata.set(String(event.eventId), event);
    },
    reset() {
      client = undefined;
      readClient = undefined;
      marketCache.clear();
      runnerNameCache.clear();
      runnerNameLoads.clear();
      runnerNameMisses.clear();
      eventPayloadCache.clear();
      eventLocks.clear();
      publicEventMetadata.clear();
      tickActivity.clear();
      lastTickAt.clear();
    },

  },
};
