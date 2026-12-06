const cron = require("node-cron");
const provider = require("../services/providerApi");
const { supportsFancyNameRepair, isFallbackFancyName, resolveFancyName, repairFancyNames } = require("../services/fancyNameService");
const { getSourcePool } = require("../config/sourceDb");
const mirrorDb = require("../config/mirrorDb");
const {
  unsubscribeEventMarkets,
  subscribeMarkets,
  isMarketSuppressed,
  markMarketsClosed,
  markMarketsReopened,
} = require("../services/marketSubscriptionService");
const websocket = require("../services/websocketService");
const logger = require("../utils/logger");
const { writeBallByBallDiscoveryLog } = require("../utils/ballByBallFileLogger");
const marketTrace = require("../utils/marketTrace");
const cronConfig = require("../config/cron");
const redisStore = require("../config/redis");
const { publishEventSnapshot } = require("../services/frontendSocketService");
const { integer, csvIntegers } = require("../config/env");
const { eventInWindow, eventWindowSql } = require("../utils/eventWindow");
const { setBounded } = require("../utils/boundedMap");
const { retryDeadlock } = require("../utils/dbRetry");
const { handleSocketGameOver } = require("./resultSync");
const lifecycle = require("../services/eventLifecyclePolicy");
const { isPrimaryMarket } = require("../utils/primaryMarket");
const {
  FANCY_MARKET_TYPES,
  REGULAR_MARKET_TYPES,
  FANCY_MARKET_REQUESTS,
  MARKET_TYPES,
  DISCOVERABLE_MARKET_TYPES,
} = require("../config/marketTypes");
let running = false;
let liveCleanupRunning = false;
let ballByBallRunning = false;
let lineMarketRunning = false;
const lineMarketFingerprints = new Map();
let ballByBallStartedAt = 0;
let ballByBallCycleSequence = 0;
let lastBallByBallDataAgeWarningAt = 0;
const ballByBallActiveSnapshots = new Map();
const queuedDiscoveryLanes = new Set();
const runnerMisses = new Map();
const mirrorRunnersConfirmed = new Map();
const mirrorRunnerChecks = new Map();
const initialPriceSeeded = new Map();
const seedsInFlight = new Set();
// Active line markets seen by the discovery cycle; the price-refresh loop polls only these.
const activeLineMarkets = new Map();
const LINE_PRICE_SEEN_TTL_MS = 15000;
let linePriceRefreshRunning = false;
const missingLineMarketPasses = new Map();
// t_matchfancy.isactive is deliberately never written by discovery (b37c410), so a closed
// market still reads as active on every later upsert. Remember what this process already
// deactivated so the deactivation (Redis removal, vendor unsubscribe) runs once per market,
// not on every discovery cycle. A market that reopens is forgotten and can close again.
const deactivatedFancies = new Map();
const discoveryFingerprints = new Map();
const lastFullDiscoveryAt = new Map();
const lastPrimaryDiscoveryAt = new Map();
const state = {
  running: false,
  lastStartedAt: null,
  lastCompletedAt: null,
  lastError: null,
  lastResult: null,
};

function providerDataAge(rows, now = Date.now()) {
  const ages = (rows || [])
    .filter((market) => market?.isActive !== false && market?.gameOver !== true)
    .map((market) => Date.parse(market?.updatedAt))
    .filter(Number.isFinite)
    .map((updatedAt) => Math.max(0, now - updatedAt));
  return ages.length
    ? { samples: ages.length, averageMs: Math.round(ages.reduce((sum, age) => sum + age, 0) / ages.length), maxMs: Math.max(...ages) }
    : { samples: 0, averageMs: null, maxMs: null };
}
const DB_WRITE_BATCH_SIZE = integer("MARKET_DB_WRITE_BATCH_SIZE", 500, { min: 50, max: 5000 });
const DISCOVERY_CACHE_LIMIT = integer("MARKET_DISCOVERY_CACHE_LIMIT", 50000, { min: 1000 });
const MISSING_LINE_MARKET_PASSES = integer("MARKET_MISSING_LINE_PASSES", 2, { min: 1, max: 20 });
const DISCOVERY_CONCURRENCY = integer("MARKET_DISCOVERY_CONCURRENCY", 4, { min: 1, max: 16 });

async function settleWithConcurrency(items, mapper, concurrency = DISCOVERY_CONCURRENCY) {
  const results = new Array(items.length);
  let cursor = 0;
  async function worker() {
    while (cursor < items.length) {
      const index = cursor;
      cursor += 1;
      try {
        results[index] = { status: "fulfilled", value: await mapper(items[index], index) };
      } catch (reason) {
        results[index] = { status: "rejected", reason };
      }
    }
  }
  const workerCount = Math.min(Math.max(1, concurrency), items.length);
  await Promise.all(Array.from({ length: workerCount }, worker));
  return results;
}

function discoveryEventBatchSize(lane, sportId) {
  // The provider caps large market responses. A single cricket event can contain
  // more than a thousand current and historical markets, so batching cricket
  // events can silently truncate both future and active snapshots and leave
  // valid markets hidden until the event enters the active discovery window.
  if (lane === "active" || Number(sportId) === cricketSportId()) return 1;
  return integer("MARKET_DISCOVERY_EVENT_BATCH_SIZE", 10, { min: 1, max: 100 });
}

function lineMarketEventBatches(events) {
  return chunks(events || [], integer("LINE_MARKET_EVENT_BATCH_SIZE", 10, { min: 1, max: 20 }));
}

function cricketSportId() {
  return integer("CRICKET_SPORT_ID", 4, { min: 1 });
}

function prioritizedDiscoveryEvents(events, lane = "active", now = Date.now()) {
  const cricketId = cricketSportId();
  const nonCricketIntervalMs = integer("NON_CRICKET_DISCOVERY_MS", 30000, { min: 15000 });
  return (events || [])
    .filter((event) => {
      const sportId = Number(event.sportId);
      if (lane !== "active" || sportId === cricketId) return true;
      return now - (lastPrimaryDiscoveryAt.get(`${lane}:${sportId}`) || 0) >= nonCricketIntervalMs;
    })
    .sort((left, right) => {
      const leftPriority = Number(left.sportId) === cricketId ? 0 : 1;
      const rightPriority = Number(right.sportId) === cricketId ? 0 : 1;
      return leftPriority - rightPriority || Number(left.eventId) - Number(right.eventId);
    });
}

function discoveryEventBatches(events, lane) {
  const bySport = new Map();
  for (const event of events || []) {
    const sportId = Number(event.sportId);
    if (!bySport.has(sportId)) bySport.set(sportId, []);
    bySport.get(sportId).push(Number(event.eventId));
  }
  return [...bySport.entries()].flatMap(([sportId, eventIds]) =>
    chunks(eventIds, discoveryEventBatchSize(lane, sportId)).map((eids) => ({ eids, sportId })),
  );
}

function typedDiscoveryRequests(sportId) {
  if (Number(sportId) === cricketSportId()) return [REGULAR_MARKET_TYPES, ...FANCY_MARKET_REQUESTS];
  return [["match-odd", "winner-market", "goals"]];
}

function isBallByBallDiscoveryRequest(sportId, type) {
  return (
    Number(sportId) === cricketSportId() &&
    Array.isArray(type) &&
    type.length === 1 &&
    String(type[0]).toLowerCase() === "ball-by-ball"
  );
}

function typedDiscoveryThrottle(lane, sportId) {
  return {
    key: `${lane}:${sportId}:full`,
    intervalMs:
      Number(sportId) === cricketSportId()
        ? integer("MARKET_FULL_DISCOVERY_MS", 60000, { min: 10000 })
        : integer("NON_CRICKET_FULL_DISCOVERY_MS", 300000, { min: 60000 }),
  };
}

function discoveryPriority(sportId, lane = "active") {
  if (Number(sportId) === cricketSportId()) return 3;
  return lane === "active" ? 6 : 8;
}

function nextDiscoveryLane(lanes) {
  if (lanes.has("future")) return "future";
  if (lanes.has("active")) return "active";
  return null;
}

function queueDiscoveryLane(lane) {
  queuedDiscoveryLanes.add(lane === "future" ? "future" : "active");
}

function drainQueuedDiscovery() {
  if (running || liveCleanupRunning) return;
  const lane = nextDiscoveryLane(queuedDiscoveryLanes);
  if (!lane) return;
  queuedDiscoveryLanes.delete(lane);
  setImmediate(() => void requestStoredEventMarkets(lane).catch(() => {}));
}

function chunks(items, size = DB_WRITE_BATCH_SIZE) {
  const result = [];
  for (let index = 0; index < items.length; index += size) result.push(items.slice(index, index + size));
  return result;
}

function marketFingerprint(market) {
  return JSON.stringify([
    market.eventId,
    market.sportId,
    market.marketName,
    market.marketType,
    market.matchName,
    market.openDate,
    market.inPlay,
    market.gameOver,
    market.recalled,
    market.isActive,
    market.status,
    market.betDelay,
    market.displayMessage,
    market.seriesId,
  ]);
}

function ballByBallSnapshotDelta(markets, previousSnapshot = new Map()) {
  const nextSnapshot = new Map(previousSnapshot);
  const changed = [];
  const explicitlyDeactivated = [];
  let active = 0;
  let unchanged = 0;

  for (const market of markets || []) {
    const marketId = String(market.marketId);
    const isActive = market.isActive && !market.gameOver && !market.recalled;
    if (isActive) {
      active += 1;
      const fingerprint = marketFingerprint(market);
      if (previousSnapshot.get(marketId) === fingerprint) unchanged += 1;
      else changed.push(market);
      nextSnapshot.set(marketId, fingerprint);
      continue;
    }

    // Vendor snapshots intermittently omit active rows. Retire a row only when
    // the vendor explicitly returns it as inactive or game-over.
    if (previousSnapshot.has(marketId)) {
      changed.push(market);
      explicitlyDeactivated.push(marketId);
      nextSnapshot.delete(marketId);
    }
  }

  return { nextSnapshot, changed, explicitlyDeactivated, active, unchanged };
}

// Records a discovery row only when its vendor-reported state changed since the last one traced.
function traceDiscoveryRow(market, source) {
  const state = {
    isActive: market.isActive,
    gameOver: market.gameOver,
    recalled: market.recalled,
    status: market.status ?? null,
    name: market.marketName ?? null,
    ballLine: market.ballLine ?? null,
  };
  marketTrace.traceChange(
    "discovery",
    "discovery.row",
    { eventId: market.eventId, marketId: market.marketId, source, ...state, providerTs: market.providerTimestamp ?? null },
    state,
    { marketType: market.marketType },
  );
}

// In the active lane, ball-by-ball rows in the broad discovery snapshot lag the dedicated
// ball-by-ball poller (which runs every second for the same active cricket events) by minutes:
// a ball that is live can still read inactive there. Letting them persist or reconcile removed
// live balls from the payload every cycle and marked them closed. The poller owns them; the
// broad pass still uses them as event-liveness evidence.
function ownedByBallByBallPoller(market, lane) {
  return lane === "active" && market?.marketType === "ball-by-ball";
}

function inferredMarketType(marketId, providedType) {
  const explicit = String(providedType || "")
    .trim()
    .toLowerCase();
  if (explicit) return explicit === "bookmaker2" ? "bookmaker" : explicit;
  const id = String(marketId || "")
    .trim()
    .toUpperCase();
  if (id.endsWith("-BM2")) return "bookmaker";
  if (id.endsWith("-F2")) return "session";
  if (id.endsWith("-OE")) return "odd-even";
  if (id.endsWith("-KD")) return "khado";
  if (id.endsWith("-F3")) return "other-market";
  if (id.endsWith("-BB")) return "ball-by-ball";
  if (id.endsWith("-CC")) return "cricket-casino";
  if (id.endsWith("-MT")) return "meter";
  return "unknown";
}

function fallbackMarketName(marketType, marketId) {
  const names = {
    session: "Fancy2",
    "odd-even": "OddEven",
    khado: "Khado",
    "other-market": "OtherMarket",
    "ball-by-ball": "BallByBall",
    "cricket-casino": "CricketCasino",
    meter: "Meter",
  };
  return names[marketType] || `Market ${marketId}`;
}

function isGenericFancyName(name, marketType, marketId = "") {
  const normalized = String(name || "")
    .trim()
    .toLowerCase()
    .replace(/[\s-]+/g, "");
  const fallback = fallbackMarketName(marketType, marketId)
    .trim()
    .toLowerCase()
    .replace(/[\s-]+/g, "");
  return !normalized || normalized === fallback;
}

function vendorMarketStatus(item) {
  const value = String(item?.sb ?? item?.status ?? "")
    .trim()
    .toUpperCase();
  if (value === "S") return "SUSPENDED";
  return ["OPEN", "SUSPENDED"].includes(value) ? value : null;
}

function marketRows(response, eventsById) {
  const rows = Array.isArray(response?.data) ? response.data : Array.isArray(response) ? response : [];
  return rows
    .map((item) => {
      const event = eventsById.get(String(item?.eventId));
      const marketId = String(item?.id || "").trim();
      const inferredBookmaker2 = /-BM2$/i.test(marketId);
      const marketType = inferredMarketType(marketId, item?.type);
      const bookmaker = marketType === "bookmaker";
      const fancy = FANCY_MARKET_TYPES.has(marketType);
      const zeroCommission =
        bookmaker && ["bookmaker 0%comm", "0%comm"].includes(String(item?.name || "").toLowerCase());
      const providedName = String(item?.name || "").trim();
      const ballLine = item?.ballLine == null ? null : String(item.ballLine).trim();
      const numberedBallName =
        marketType === "ball-by-ball" && ballLine && !providedName.startsWith(`${ballLine} `)
          ? `${ballLine} ${providedName}`.trim()
          : providedName;
      const displayMessage =
        item?.inPlayFilter == null ? null : String(item.inPlayFilter).trim().slice(0, 255) || null;
      const marketName = inferredBookmaker2
        ? "Bookmaker2"
        : zeroCommission
          ? "Bookmaker"
          : numberedBallName || fallbackMarketName(marketType, marketId);
      return {
        marketId,
        eventId: Number(item?.eventId),
        sportId: Number(item?.sportId),
        marketName,
        // The vendor lists some markets with neither name nor type (and no runners);
        // they only ever carry the `Market <id>` fallback and must not create rows.
        unnamed: !providedName && marketType === "unknown" && !inferredBookmaker2,
        marketType,
        matchName: event?.eventName || null,
        openDate: event?.openDate || null,
        inPlay: Boolean(event?.inPlay),
        gameOver: marketType === "line-market" ? item?.gameOver === true : Boolean(item?.gameOver),
        recalled: item?.rt === true,
        isActive: item?.isActive !== false,
        status: vendorMarketStatus(item),
        providerTimestamp: item?.updatedAt ?? item?.t ?? null,
        // Default for a new market only: Bookmaker and Bookmaker2 take no delay, everything else 2s.
        // Rediscovery never rewrites it, so an admin's change sticks.
        betDelay: bookmaker ? 0 : 2,
        minBet: 100,
        maxBet: fancy ? 100000 : bookmaker ? 25000 : 10000,
        ballLine: marketType === "ball-by-ball" && ballLine ? Number(ballLine) : null,
        displayMessage,
        seriesId: event?.seriesId ?? null,
      };
    })
    .filter(
      (item) =>
        redisStore.validMarketIdentifier(item.marketId) &&
        Number.isInteger(item.eventId) &&
        Number.isInteger(item.sportId) &&
        item.marketName &&
        (DISCOVERABLE_MARKET_TYPES.has(item.marketType) || (item.isActive && !item.gameOver)),
    );
}

function isMarketSnapshotResponse(response) {
  return Boolean(
    Array.isArray(response) || (response && response.status !== false && Array.isArray(response.data)),
  );
}

// The vendor can return contradictory states for the same market between the
// unfiltered request and a typed request. Treat the responses as a union: a
// market remains active when any response says it is active. It is deactivated
// only when every response containing that ID agrees that it is inactive.
function mergeDiscoveredMarkets(markets) {
  const merged = new Map();
  for (const market of markets || []) {
    const current = merged.get(market.marketId);
    if (!current) {
      merged.set(market.marketId, market);
      continue;
    }
    const currentActive = current.isActive && !current.gameOver;
    const incomingActive = market.isActive && !market.gameOver;
    const preferIncomingMetadata =
      (current.marketType === "unknown" && market.marketType !== "unknown") ||
      (isGenericFancyName(current.marketName, current.marketType, current.marketId) &&
        !isGenericFancyName(market.marketName, market.marketType, market.marketId));
    const metadata = preferIncomingMetadata ? market : current;
    merged.set(market.marketId, {
      ...metadata,
      isActive: currentActive || incomingActive,
      gameOver: !currentActive && !incomingActive && (current.gameOver || market.gameOver),
    });
  }
  return [...merged.values()];
}

function oddsType(marketId) {
  const id = String(marketId).toUpperCase();
  if (id.includes("F2")) return "F2";
  if (id.includes("OE")) return "OE";
  if (id.includes("KD")) return "KD";
  if (id.includes("F3")) return "F3";
  if (id.includes("BB")) return "BB";
  if (id.includes("CC")) return "CC";
  if (!id.includes("-") || id.startsWith("1.")) return "LINE";
  return "UNKNOWN";
}

function storedInFancyTable(market) {
  return FANCY_MARKET_TYPES.has(market?.marketType) || market?.marketType === "line-market";
}

function primaryMarketLifecycle(markets) {
  const byEvent = new Map();
  for (const market of markets || []) {
    if (!isPrimaryMarket(market)) continue;
    if (!byEvent.has(market.eventId)) byEvent.set(market.eventId, []);
    byEvent.get(market.eventId).push(market);
  }
  return [...byEvent.entries()].map(([eventId, primaryMarkets]) => {
    const hasActivePrimary = primaryMarkets.some((market) => market.isActive && !market.gameOver);
    // A suspended primary (isActive=false without gameOver, e.g. a Test at stumps) is still
    // running; the event is terminal only once every primary market has reached game-over.
    const unfinished = primaryMarkets.some((market) => !market.gameOver);
    const terminal = primaryMarkets.find((market) => market.gameOver);
    return {
      eventId: Number(eventId),
      active: hasActivePrimary,
      terminalMarketId: unfinished ? null : terminal?.marketId || null,
    };
  });
}

function terminalPrimaryMarketIds(markets) {
  return primaryMarketLifecycle(markets)
    .map((state) => state.terminalMarketId)
    .filter(Boolean);
}

async function upsertFancies(fancies) {
  if (!fancies.length) return { inserted: 0, updated: 0, fancyIds: [], deactivatedFancyIds: [] };
  fancies = [...fancies].sort((left, right) => String(left.marketId).localeCompare(String(right.marketId)));
  const connection = await getSourcePool().getConnection();
  let inserted = 0;
  let updated = 0;
  try {
    const ids = fancies.map((fancy) => fancy.marketId);
    const [existingRows] = await connection.query(
      `SELECT fancyid,name,isactive,status FROM t_matchfancy WHERE fancyid IN (${ids.map(() => "?").join(",")})`,
      ids,
    );
    const existing = new Map(
      existingRows.map((row) => [
        String(row.fancyid),
        { isActive: Number(row.isactive) === 1, status: row.status, name: row.name },
      ]),
    );
    const writable = fancies.filter(
      (fancy) =>
        existing.has(fancy.marketId) ||
        (fancy.isActive && !fancy.gameOver) ||
        fancy.marketType === "line-market",
    );
    inserted = writable.filter((fancy) => !existing.has(fancy.marketId)).length;
    updated = writable.length - inserted;
    for (const fancy of writable) {
      if (!supportsFancyNameRepair(fancy.marketId)) continue;
      const storedName = existing.get(fancy.marketId)?.name;
      if (!isFallbackFancyName(storedName)) fancy.marketName = storedName;
      else fancy.marketName = await resolveFancyName(fancy.marketId, fancy.marketName);
    }
    for (const batch of chunks(writable)) {
      await retryDeadlock(async () => {
        await connection.beginTransaction();
        try {
          const values = batch.map((fancy) => {
            const active = fancy.isActive && !fancy.gameOver;
            const marketStatus = fancy.status || existing.get(fancy.marketId)?.status || "OPEN";
            return [
              fancy.marketId,
              fancy.marketName,
              oddsType(fancy.marketId),
              marketStatus,
              fancy.maxBet,
              fancy.betDelay,
              fancy.minBet,
              fancy.maxBet,
              fancy.eventId,
              false,
              true,
              fancy.marketType,
              active,
              active,
              "",
              fancy.displayMessage,
              new Date(),
              fancy.matchName,
              fancy.sportId,
              "RS",
              1,
              fancy.inPlay,
              fancy.maxBet,
            ];
          });
          // As for t_market: remarks are only replaced by another message, never cleared by a null.
          await connection.query(
            `INSERT INTO t_matchfancy
              (fancyid,name,oddstype,status,maxliabilityper_market,betdelay,minbet,maxbet,eventid,
               issuspendedbyadmin,isactive,mtype,isshow,is_show,suspendedby,remarks,createdon,matchname,
               sportid,provider,isbettable,isplay,maxliabilityperbet) VALUES ?
             ON DUPLICATE KEY UPDATE
               updatedon=IF(
                 NOT (status <=> VALUES(status)) OR NOT (isplay <=> VALUES(isplay)) OR
                 NOT (remarks <=> COALESCE(VALUES(remarks),remarks)),
                 NOW(),updatedon
               ),
               name=IF(VALUES(mtype)='ball-by-ball' AND VALUES(name) REGEXP '^[0-9]+([.][0-9]+)? ',VALUES(name),name),
               status=VALUES(status),isplay=VALUES(isplay),remarks=COALESCE(VALUES(remarks),remarks)`,
            [values],
          );
          await connection.commit();
        } catch (error) {
          await connection.rollback();
          throw error;
        }
      });
      // Repair only fallback names, after releasing the batch row locks.
      // Historical-only repairs belong to scripts/repair-fancy-name.js.
      for (const fancy of batch) {
        if (isFallbackFancyName(existing.get(fancy.marketId)?.name)) {
          await repairFancyNames(connection, fancy.marketId, fancy.marketName);
        }
      }
    }
    const deactivatedFancyIds = [];
    for (const fancy of writable) {
      const marketId = String(fancy.marketId);
      const previous = existing.get(fancy.marketId);
      const closed = !fancy.isActive || fancy.gameOver;
      if (!closed && deactivatedFancies.delete(marketId)) markMarketsReopened([marketId]);
      const deactivated =
        closed &&
        !deactivatedFancies.has(marketId) &&
        (previous?.isActive || (!previous && fancy.marketType === "line-market"));
      if (deactivated) {
        deactivatedFancyIds.push(fancy.marketId);
        setBounded(deactivatedFancies, marketId, true, DISCOVERY_CACHE_LIMIT);
      }
      // Discovery re-upserts every fancy each cycle; trace only a change of what was written.
      const written = { isActive: fancy.isActive, gameOver: fancy.gameOver, status: fancy.status ?? null };
      marketTrace.traceChange(
        "db-upsert",
        "db.upsert",
        {
          eventId: fancy.eventId,
          marketId: fancy.marketId,
          action: previous ? "updated" : "inserted",
          ...written,
          wasActive: previous ? previous.isActive : null,
          deactivated,
        },
        written,
        { marketType: fancy.marketType },
      );
      if (deactivated && fancy.marketType === "line-market") {
        logger.info("[LineMarket] deactivated from vendor flags", {
          eventId: fancy.eventId, marketId: fancy.marketId, name: fancy.marketName,
          reason: fancy.gameOver ? "vendor-game-over" : "vendor-inactive",
          evidence: { isActive: fancy.isActive, gameOver: fancy.gameOver, status: fancy.status },
        });
      }
    }
    markMarketsClosed(deactivatedFancyIds);
    return { inserted, updated, fancyIds: ids, deactivatedFancyIds };
  } finally {
    connection.release();
  }
}

async function upsertMarkets(markets) {
  if (!markets.length) return { inserted: 0, updated: 0, marketIds: [], deactivatedMarketIds: [] };
  markets = [...markets].sort((left, right) => String(left.marketId).localeCompare(String(right.marketId)));
  const connection = await getSourcePool().getConnection();
  let inserted = 0;
  let updated = 0;
  const deactivatedMarketIds = [];
  try {
    await connection.beginTransaction();
    const ids = markets.map((market) => market.marketId);
    const [existingRows] = await connection.query(
      `SELECT marketid,isactive FROM t_market WHERE marketid IN (${ids.map(() => "?").join(",")})`,
      ids,
    );
    const existing = new Map(existingRows.map((row) => [String(row.marketid), Number(row.isactive) === 1]));
    // A market misclassified as regular (e.g. vendor omits its type in the unfiltered
    // snapshot) must not create a duplicate placeholder row for an ID already tracked
    // as fancy — t_matchfancy stays the authoritative registration for that ID.
    const [fancyRows] = await connection.query(
      `SELECT fancyid FROM t_matchfancy WHERE fancyid IN (${ids.map(() => "?").join(",")})`,
      ids,
    );
    const registeredAsFancy = new Set(fancyRows.map((row) => String(row.fancyid)));
    const writable = markets.filter(
      (market) =>
        existing.has(market.marketId) ||
        (!registeredAsFancy.has(market.marketId) && market.isActive && !market.gameOver && !market.unnamed),
    );
    inserted = writable.filter((market) => !existing.has(market.marketId)).length;
    updated = writable.length - inserted;
    for (const market of writable) {
      if (existing.get(market.marketId) && (!market.isActive || market.gameOver)) {
        deactivatedMarketIds.push(market.marketId);
      }
    }
    await require("../services/pendingResultQueue").enqueue(deactivatedMarketIds);
    for (const batch of chunks(writable)) {
      const values = batch.map((market) => [
        market.marketId,
        market.sportId,
        market.eventId,
        market.marketName,
        market.matchName,
        true,
        market.isActive && !market.gameOver,
        new Date(),
        new Date(),
        market.openDate,
        market.minBet,
        market.maxBet,
        market.betDelay,
        market.inPlay,
        1,
        500,
        1,
        500,
        false,
        market.displayMessage,
        false,
        false,
        0,
        1000000,
        false,
        market.seriesId,
      ]);
      // A stored display message is only replaced by another message, never cleared by a null.
      await connection.query(
        `INSERT INTO t_market
          (marketid,sportid,eventid,marketname,matchname,status,isactive,createdon,updatedon,opendate,
           minbet,maxbet,betdelay,inplay,minbetrate,maxbetrate,min_bet_rate,max_bet_rate,is_redis_updated,display_message,
           issuspended,is_rolled_back,maximum_profit,maximumprofit,betlock,seriesid) VALUES ?
         ON DUPLICATE KEY UPDATE
           marketname=IF(VALUES(marketname)=CONCAT('Market ',marketid),marketname,VALUES(marketname)),
           matchname=VALUES(matchname),
           opendate=VALUES(opendate),sportid=VALUES(sportid),eventid=VALUES(eventid),
           seriesid=VALUES(seriesid),inplay=IF(inplay=1,1,VALUES(inplay)),
           status=VALUES(status),isactive=VALUES(isactive),
           display_message=COALESCE(VALUES(display_message),display_message),updatedon=NOW()`,
        [values],
      );
    }
    await connection.commit();
    return {
      inserted,
      updated,
      marketIds: markets
        .filter((market) => market.isActive && !market.gameOver && !(market.unnamed && !existing.has(market.marketId)))
        .map((market) => market.marketId),
      deactivatedMarketIds,
    };
  } catch (error) {
    await connection.rollback();
    throw error;
  } finally {
    connection.release();
  }
}

function bookmaker2BaseMarketId(marketId) {
  const normalized = String(marketId || "").trim();
  return /-BM2$/i.test(normalized) ? normalized.replace(/-BM2$/i, "") : null;
}

function runnerSourceMarketId(marketId) {
  return String(marketId);
}

function runnerLookupMarketIds(marketIds) {
  return [...new Set((marketIds || []).map(String))];
}

function enforceBookmaker2Eligibility(markets) {
  const byId = new Map((markets || []).map((market) => [String(market.marketId), market]));
  return (markets || []).map((market) => {
    const baseMarketId = bookmaker2BaseMarketId(market.marketId);
    if (!baseMarketId) return market;
    const baseMarket = byId.get(baseMarketId);
    // Only the Match Odds clone belongs in the Bookmaker2 section. When the
    // vendor also exposes BM2 clones for Tied/Completed/etc., retain them as
    // explicit inactive records so reconciliation removes old Redis rows.
    if (baseMarket && baseMarket.marketType !== "match-odd") {
      return { ...market, isActive: false };
    }
    return market;
  });
}

async function marketsMissingRunners(marketIds) {
  if (!marketIds.length) return [];
  const lookupIds = runnerLookupMarketIds(marketIds);
  const [rows] = await getSourcePool().query(
    `SELECT DISTINCT marketid FROM t_selectionid WHERE marketid IN (${lookupIds.map(() => "?").join(",")})`,
    lookupIds,
  );
  const present = new Set(rows.map((row) => String(row.marketid)));
  const now = Date.now();
  for (const [marketId, expiresAt] of runnerMisses) if (expiresAt <= now) runnerMisses.delete(marketId);
  return marketIds.filter((marketId) => {
    const normalized = String(marketId);
    return !runnerMisses.has(normalized) && !present.has(normalized);
  });
}

async function fetchAndStoreRunners(marketIds) {
  const missing = await marketsMissingRunners(marketIds);
  const marketsBySource = new Map();
  for (const marketId of missing) {
    const sourceMarketId = runnerSourceMarketId(marketId);
    if (!marketsBySource.has(sourceMarketId)) marketsBySource.set(sourceMarketId, []);
    marketsBySource.get(sourceMarketId).push(marketId);
  }
  const responses = await settleWithConcurrency(
    [...marketsBySource.entries()],
    async ([sourceMarketId, targetMarketIds]) => ({
      sourceMarketId,
      targetMarketIds,
      response: await provider.runners(sourceMarketId),
    }),
  );
  const runners = responses.flatMap((result) => {
    if (result.status !== "fulfilled") return [];
    const { targetMarketIds, response } = result.value;
    const rows = Array.isArray(response?.data) ? response.data : Array.isArray(response) ? response : [];
    return targetMarketIds.flatMap((marketId) =>
      rows
        .map((runner) => ({
          marketId,
          selectionId: Number(runner?.runnerId ?? runner?.selectionId),
          runnerName: String(runner?.name ?? runner?.nation ?? "").trim(),
        }))
        .filter((runner) => Number.isInteger(runner.selectionId) && runner.runnerName),
    );
  });
  const missTtlMs = integer("RUNNER_MISS_CACHE_MS", 300000, { min: 10000 });
  for (const result of responses) {
    if (result.status !== "fulfilled") continue;
    const { targetMarketIds, response } = result.value;
    const rows = Array.isArray(response?.data) ? response.data : Array.isArray(response) ? response : [];
    for (const marketId of targetMarketIds) {
      if (!rows.length) runnerMisses.set(String(marketId), Date.now() + missTtlMs);
      else runnerMisses.delete(String(marketId));
    }
  }
  if (runners.length) {
    const connection = await getSourcePool().getConnection();
    try {
      await connection.beginTransaction();
      for (const batch of chunks(runners)) {
        const values = batch.map((runner) => [
          new Date(),
          runner.marketId,
          runner.runnerName,
          runner.selectionId,
          false,
        ]);
        await connection.query(
          `INSERT INTO t_selectionid
             (createdon,marketid,runner_name,selectionid,is_redis_updated) VALUES ?
           ON DUPLICATE KEY UPDATE runner_name=VALUES(runner_name)`,
          [values],
        );
      }
      await connection.commit();
    } catch (error) {
      await connection.rollback();
      throw error;
    } finally {
      connection.release();
    }
  }
  const missingIds = new Set(missing.map(String));
  let mirrorRepairedMarkets = 0;
  try {
    mirrorRepairedMarkets = await healMirrorRunners(marketIds.filter((marketId) => !missingIds.has(String(marketId))));
  } catch (error) {
    logger.warn("[MarketDiscovery] mirror runner check failed", { error: error.message });
  }
  return {
    requestedMarkets: missing.length,
    storedRunners: runners.length,
    storedMarketIds: [...new Set(runners.map((runner) => String(runner.marketId)))],
    failedMarkets: responses.filter((result) => result.status === "rejected").length,
    mirrorRepairedMarkets,
  };
}

// Runners are only fetched while the source lacks them, so source runners that never reached
// the mirror (written before mirroring began, or a lost outbox entry) would leave the market
// runnerless there for good. Such rows are re-queued from the source through the outbox.
async function healMirrorRunners(marketIds) {
  let repaired = 0;
  // Each client database is checked on its own; one being down must not skip the others.
  for (const prefix of mirrorDb.mirrorTargets()) {
    try {
      repaired += await healTargetRunners(prefix, marketIds);
    } catch (error) {
      logger.warn("[MarketDiscovery] mirror runner check failed", { prefix, error: error.message });
    }
  }
  return repaired;
}

async function healTargetRunners(prefix, marketIds) {
  const now = Date.now();
  // Cache keys carry the prefix: a market confirmed in one client database says nothing of another.
  const cacheKey = (marketId) => `${prefix}|${marketId}`;
  const candidates = runnerLookupMarketIds(marketIds).filter(
    (marketId) =>
      !mirrorRunnersConfirmed.has(cacheKey(marketId)) && !((mirrorRunnerChecks.get(cacheKey(marketId)) || 0) > now),
  );
  if (!candidates.length) return 0;
  // Only markets the client database holds: one it excludes (or has not received yet) needs no runners.
  const [mirrorRows] = await mirrorDb.getMirrorPool(prefix).query(
    `SELECT m.marketid, EXISTS(SELECT 1 FROM t_selectionid s WHERE s.marketid=m.marketid) AS has_runners
       FROM t_market m WHERE m.marketid IN (${candidates.map(() => "?").join(",")})`,
    candidates,
  );
  const withRunners = new Set(
    mirrorRows.filter((row) => Number(row.has_runners)).map((row) => String(row.marketid)),
  );
  for (const marketId of withRunners) {
    setBounded(mirrorRunnersConfirmed, cacheKey(marketId), true, DISCOVERY_CACHE_LIMIT);
  }
  // Re-checked after a cooldown, by when the queued rows have normally been applied.
  const cooldownMs = integer("MIRROR_RUNNER_CHECK_COOLDOWN_MS", 600000, { min: 60000 });
  for (const marketId of candidates.filter((id) => !withRunners.has(id))) {
    setBounded(mirrorRunnerChecks, cacheKey(marketId), now + cooldownMs, DISCOVERY_CACHE_LIMIT);
  }
  const absent = mirrorRows.map((row) => String(row.marketid)).filter((marketId) => !withRunners.has(marketId));
  if (!absent.length) return 0;
  const [rows] = await getSourcePool().query(
    `SELECT createdon,marketid,runner_name,selectionid,is_redis_updated FROM t_selectionid
      WHERE marketid IN (${absent.map(() => "?").join(",")}) ORDER BY id ASC`,
    absent,
  );
  if (!rows.length) return 0;
  for (const batch of chunks(rows)) {
    mirrorDb.queueForMirror(
      `INSERT INTO t_selectionid
         (createdon,marketid,runner_name,selectionid,is_redis_updated) VALUES ?
       ON DUPLICATE KEY UPDATE runner_name=VALUES(runner_name)`,
      [batch.map((row) => [row.createdon, row.marketid, row.runner_name, row.selectionid, row.is_redis_updated])],
      prefix,
    );
  }
  const repaired = [...new Set(rows.map((row) => String(row.marketid)))];
  logger.warn("[MarketDiscovery] queued source runners missing from the mirror", {
    prefix,
    markets: repaired.length,
    runners: rows.length,
    sample: repaired.slice(0, 10),
  });
  return repaired.length;
}

async function regularMarketsWithRunners(markets) {
  const ids = [...new Set((markets || []).map((market) => String(market.marketId)).filter(Boolean))];
  if (!ids.length) return [];
  const lookupIds = runnerLookupMarketIds(ids);
  const [rows] = await getSourcePool().query(
    `SELECT marketid,selectionid,runner_name FROM t_selectionid
      WHERE marketid IN (${lookupIds.map(() => "?").join(",")}) ORDER BY id ASC`,
    lookupIds,
  );
  const byMarket = new Map();
  for (const row of rows) {
    const marketId = String(row.marketid);
    if (!byMarket.has(marketId)) byMarket.set(marketId, []);
    byMarket.get(marketId).push({ selectionId: row.selectionid, runnerName: row.runner_name });
  }
  return markets.map((market) => {
    const marketId = String(market.marketId);
    return {
      ...market,
      runners: byMarket.get(marketId) || [],
    };
  });
}

// Match Odds/Bookmaker only start ticking once the live socket subscription opens
// (inside the active window), which can leave them hidden as WAITING placeholders
// for hours on far-future cricket events. Seed an initial runners() snapshot as
// soon as discovery finds them, the same way TOSS was always seeded early, so a
// real price shows immediately instead of waiting for the subscription window.
// Scoped to actual per-fixture market types only (by vendor marketType, not name
// guessing) — a name-based check also swept in season-long outright markets like
// "Winner"/"Winner Bookmaker.", which stay isActive for a whole tournament and
// then never stop showing once seeded with real prices.
const SEEDABLE_MARKET_TYPES = new Set(["match-odd", "bookmaker", "toss", "line-market"]);

function isSeedableRegularMarket(market) {
  return SEEDABLE_MARKET_TYPES.has(String(market.marketType || "").toLowerCase());
}

// A line market's periodic price refresh is one vendor call per market, so it runs in its own
// loop (see startLinePriceRefresh). Discovery only seeds line markets it has never priced.
async function seedInitialMarketPrices(markets, { refreshLines = true } = {}) {
  const now = Date.now();
  const lineRefreshMs = integer("LINE_MARKET_PRICE_REFRESH_MS", 2000, { min: 500, max: 60000 });
  const seedableMarkets = (markets || []).filter(
    (market) => {
      const marketId = String(market.marketId);
      const lineMarket = String(market.marketType || "").toLowerCase() === "line-market";
      const seededAt = Number(initialPriceSeeded.get(marketId)) || 0;
      return market.isActive &&
      !market.gameOver &&
      !seedsInFlight.has(marketId) &&
      (!initialPriceSeeded.has(marketId) || (lineMarket && refreshLines && now - seededAt >= lineRefreshMs)) &&
      // Already receiving live ticks (or a prior seed already landed) — no vendor call needed.
      (lineMarket || !redisStore.getTickActivity(marketId)) &&
      isSeedableRegularMarket(market);
    },
  );
  seedableMarkets.forEach((market) => seedsInFlight.add(String(market.marketId)));
  const results = await Promise.allSettled(
    seedableMarkets.map(async (market) => {
      const response = await provider.runners(market.marketId);
      const rows = Array.isArray(response?.data) ? response.data : Array.isArray(response) ? response : [];
      if (!rows.length) return false;
      const written = await redisStore.writeTick({
        eid: market.eventId,
        mid: market.marketId,
        // No top-level status from a runners() snapshot — leave it unset so oddsPayload's
        // status() resolves to "" instead of stringifying a boolean into "true".
        r: rows.map((runner) => ({
          rid: runner.runnerId ?? runner.selectionId,
          na: runner.name ?? runner.nation,
          back: runner.back,
          lay: runner.lay,
          b1: runner.b1,
          b2: runner.b2,
          b3: runner.b3,
          l1: runner.l1,
          l2: runner.l2,
          l3: runner.l3,
          bs1: runner.br1,
          bs2: runner.br2,
          bs3: runner.br3,
          ls1: runner.lr1,
          ls2: runner.lr2,
          ls3: runner.lr3,
          sb: runner.sb,
        })),
      });
      if (written) setBounded(initialPriceSeeded, String(market.marketId), Date.now(), DISCOVERY_CACHE_LIMIT);
      return written;
    }).map((seed, index) =>
      seed.finally(() => seedsInFlight.delete(String(seedableMarkets[index].marketId))),
    ),
  );
  results.forEach((result, index) => {
    const market = seedableMarkets[index];
    if (result.status === "fulfilled" && result.value) return;
    marketTrace.traceThrottled(
      "price.seed",
      {
        eventId: market.eventId,
        marketId: market.marketId,
        error: result.status === "rejected" ? result.reason?.message ?? String(result.reason) : null,
      },
      result.status === "rejected" ? "request-failed" : "empty-or-not-written",
      { marketType: market.marketType },
    );
  });
  const seededEventIds = [...new Set(results.flatMap((result, index) =>
    result.status === "fulfilled" && result.value ? [String(seedableMarkets[index].eventId)] : []
  ))];
  return {
    requested: seedableMarkets.length,
    seeded: results.filter((result) => result.status === "fulfilled" && result.value).length,
    failed: results.filter((result) => result.status === "rejected").length,
    eventIds: seededEventIds,
  };
}

function inactiveLineMarkets(markets) {
  return (markets || []).filter(
    (market) => market.marketType === "line-market" && (!market.isActive || market.gameOver),
  );
}

// Removal is what users wait on: persist, drop from Redis and publish first. The vendor
// unsubscribe only cleans up provider state and takes over a second, so it comes last and
// callers may defer it (`unsubscribe: false`) using the returned `deactivatedMarketIds`.
async function reconcileInactiveLineMarkets(markets, { unsubscribe = true } = {}) {
  const inactive = inactiveLineMarkets(markets);
  if (!inactive.length) return { checked: 0, deactivated: 0, removed: 0, deactivatedMarketIds: [] };
  const persisted = await upsertFancies(inactive);
  redisStore.invalidateMarkets([...inactive.map((market) => market.marketId), ...persisted.fancyIds]);
  const redisDefinitions = await redisStore.reconcileRegularDefinitions(inactive);
  await Promise.allSettled(
    (redisDefinitions.changedEventIds || []).map((eventId) => publishEventSnapshot(eventId)),
  );
  const deactivatedMarketIds = persisted.deactivatedFancyIds;
  if (unsubscribe && deactivatedMarketIds.length) {
    await unsubscribeEventMarkets(deactivatedMarketIds, { source: "line-market-deactivation" });
  }
  return {
    checked: inactive.length,
    deactivated: deactivatedMarketIds.length,
    removed: redisDefinitions.removed,
    deactivatedMarketIds,
  };
}

function missingLineMarketIds(storedMarkets, vendorMarkets, missCounts = missingLineMarketPasses) {
  const present = new Set((vendorMarkets || []).map((market) => String(market.marketId)));
  const storedIds = new Set((storedMarkets || []).map((market) => String(market.marketId)));

  for (const marketId of present) missCounts.delete(marketId);
  for (const market of storedMarkets || []) {
    const marketId = String(market.marketId);
    if (present.has(marketId)) continue;
    const misses = (missCounts.get(marketId) || 0) + 1;
    missCounts.set(marketId, misses);
    marketTrace.traceThrottled(
      "discovery.omitted",
      { eventId: market.eventId, marketId, missingObservations: misses, retained: true, source: "live-cleanup" },
      "absent-from-unfiltered-response",
      { marketType: "line-market" },
    );
    if (misses === MISSING_LINE_MARKET_PASSES) logger.warn("[LineMarket] absent from unfiltered response; retained", {
      eventId: market.eventId, marketId, missingObservations: misses,
      reason: "omission-is-not-terminal-evidence",
    });
  }
  // Do not retain counters for events/markets outside the current reconciliation scope.
  for (const marketId of missCounts.keys()) {
    if (!storedIds.has(marketId) && !present.has(marketId)) missCounts.delete(marketId);
  }
  return [];
}

async function reconcileMissingLineMarkets(eventIds, vendorMarkets) {
  if (!eventIds.length) return { checked: 0, missing: 0, deactivated: 0, removed: 0 };
  const [rows] = await getSourcePool().query(
    `SELECT f.fancyid AS marketId, COALESCE(f.sportid,e.sportid) AS sportId,
            f.eventid AS eventId, f.name AS marketName,
            COALESCE(f.matchname,e.eventname) AS matchName, e.open_date AS openDate,
            f.isplay AS inPlay, f.betdelay AS betDelay, f.minbet AS minBet,
            f.maxbet AS maxBet, f.remarks AS displayMessage, e.seriesid AS seriesId
       FROM t_matchfancy f LEFT JOIN t_event e ON e.eventid=f.eventid
      WHERE f.isactive=? AND f.eventid IN (${eventIds.map(() => "?").join(",")})
        AND f.mtype=?`,
    [true, ...eventIds, "line-market"],
  );
  const stored = rows.map((row) => ({
    ...row,
    marketId: String(row.marketId),
    eventId: Number(row.eventId),
    sportId: Number(row.sportId),
    marketType: "line-market",
    inPlay: Boolean(row.inPlay),
    isActive: true,
    gameOver: false,
  }));
  const ids = new Set(missingLineMarketIds(stored, vendorMarkets));
  const inactive = stored
    .filter((market) => ids.has(market.marketId))
    .map((market) => ({ ...market, isActive: false }));
  if (!inactive.length) {
    return {
      checked: stored.length,
      missing: [...missingLineMarketPasses.values()].filter(Boolean).length,
      deactivated: 0,
      removed: 0,
    };
  }
  const result = await reconcileInactiveLineMarkets(inactive);
  for (const market of inactive) {
    missingLineMarketPasses.delete(market.marketId);
    discoveryFingerprints.delete(market.marketId);
  }
  return { checked: stored.length, missing: inactive.length, ...result };
}

async function syncMarketDiscovery(events, lane = "active") {
  if (liveCleanupRunning || running) {
    queueDiscoveryLane(lane);
    return {
      skipped: true,
      reason: liveCleanupRunning ? "live-cleanup-running" : "already-running",
      rerunQueued: true,
      queuedLane: lane,
    };
  }
  running = true;
  state.running = true;
  state.lastStartedAt = new Date().toISOString();
  state.lastError = null;
  try {
    const selectedEvents = prioritizedDiscoveryEvents(events, lane);
    const eventsById = new Map(selectedEvents.map((event) => [String(event.eventId), event]));
    const eventIds = [...eventsById.keys()].map(Number);
    // Cricket events use isolated snapshots in both lanes to avoid the provider's
    // response cap. Other future sports retain configurable batching.
    const discovered = [];
    const eventBatches = discoveryEventBatches(selectedEvents, lane);

    // First pass: one unfiltered request per event batch. Inactive line markets are
    // reconciled immediately instead of waiting for every fancy family and thousands
    // of database upserts in the full discovery pass.
    const primarySettled = await settleWithConcurrency(
      eventBatches,
      async ({ eids, sportId }) => {
        const response = await provider.markets(
          { eids },
          { priority: discoveryPriority(sportId, lane), source: `${lane}-discovery` },
        );
        return { valid: isMarketSnapshotResponse(response), rows: marketRows(response, eventsById) };
      },
    );
    const primaryRows = primarySettled.flatMap((result) =>
      result.status === "fulfilled" ? result.value.rows : [],
    );
    discovered.push(...primaryRows);
    // Commit the useful primary snapshot immediately. Typed-family discovery and runner
    // hydration are independent stages and must not prevent core markets from appearing.
    const primaryUnique = enforceBookmaker2Eligibility(mergeDiscoveredMarkets(primaryRows));
    const primaryStoredRegular = primaryUnique.filter((market) => !storedInFancyTable(market));
    const primaryStoredFancies = primaryUnique.filter(
      (market) => storedInFancyTable(market) && !ownedByBallByBallPoller(market, lane),
    );
    // Both writers can touch t_market (fancy persistence removes migrated rows), so
    // serialize them to avoid cross-transaction lock waits during busy discovery runs.
    const primaryPersisted = await retryDeadlock(() => upsertMarkets(primaryStoredRegular));
    const primaryFancyPersisted = await upsertFancies(primaryStoredFancies);
    // A currently active vendor market of any displayable family is positive
    // evidence that the event is still alive, even when Match Odds/Bookmaker is
    // absent. Clear an older terminal confirmation so the next event-sync pass
    // can restore the event to public metadata.
    const activeMarketEventIds = new Set(
      primaryRows
        .filter((market) => market.isActive && !market.gameOver)
        .map((market) => Number(market.eventId))
        .filter(Number.isInteger),
    );
    for (const eventId of activeMarketEventIds) {
      lifecycle.clearConfirmed(eventId, "active-vendor-market");
    }
    // An authoritative snapshot with no active primary market and a completed
    // Match Odds/Bookmaker record is event-terminal. Historical completed
    // primaries cannot close an event while another primary remains active.
    const terminalMarketIds = [];
    for (const primaryState of primaryMarketLifecycle(primaryRows)) {
      if (primaryState.active) {
        lifecycle.observe({
          eventId: primaryState.eventId,
          source: "market-discovery",
          terminal: false,
        });
        lifecycle.clearConfirmed(primaryState.eventId, "active-primary-market");
        continue;
      }
      if (!primaryState.terminalMarketId) {
        // Suspended but unfinished primaries cancel any pending terminal evidence.
        lifecycle.observe({ eventId: primaryState.eventId, source: "market-discovery", terminal: false });
        continue;
      }
      const decision = lifecycle.observe({
        eventId: primaryState.eventId,
        source: "market-discovery",
        terminal: true,
        evidence: { marketId: primaryState.terminalMarketId },
      });
      if (decision.execute) terminalMarketIds.push(primaryState.terminalMarketId);
    }
    const terminalCleanup = await handleSocketGameOver(terminalMarketIds);
    redisStore.invalidateMarkets([
      ...primaryPersisted.marketIds,
      ...primaryPersisted.deactivatedMarketIds,
      ...primaryFancyPersisted.fancyIds,
    ]);
    const fastLineReconciliation = await reconcileInactiveLineMarkets(primaryRows);
    // Reconcile only batches with a successful, structurally valid response. A timeout,
    // error response, or malformed body must never be interpreted as an empty market list.
    const validPrimaryEventIds = eventBatches.flatMap(({ eids }, index) =>
      primarySettled[index]?.status === "fulfilled" && primarySettled[index].value.valid ? eids : [],
    );
    const validPrimaryEventIdSet = new Set(validPrimaryEventIds.map(Number));
    const missingLineReconciliation = await reconcileMissingLineMarkets(
      validPrimaryEventIds,
      primaryRows.filter((market) => validPrimaryEventIdSet.has(market.eventId)),
    );

    // Second pass: fetch typed fallbacks needed for families the vendor can omit from
    // the unfiltered response. These no longer delay line-market deactivation.
    // Typed fallback discovery fans out into several /v1/markets calls per event.
    // Live prices arrive over the socket, so repeating this metadata-only fan-out
    // every five seconds adds no pricing freshness and can exhaust the vendor cap.
    const typedQueueLimit = integer("MARKET_TYPED_DISCOVERY_QUEUE_LIMIT", 200, { min: 1 });
    const providerQueue = provider.providerLimiter.counts();
    const typedWork =
      Number(providerQueue.QUEUED || 0) < typedQueueLimit
        ? eventBatches.flatMap(({ eids, sportId }) => {
            return typedDiscoveryRequests(sportId).flatMap((type) => {
              // Active Ball-by-Ball metadata has a dedicated synchronous two-second
              // poller below. Keep it out of the broader typed fan-out to avoid
              // duplicate vendor requests. Future discovery still uses this path.
              if (lane === "active" && isBallByBallDiscoveryRequest(sportId, type)) return [];
              const throttle = typedDiscoveryThrottle(lane, sportId);
              if (Date.now() - (lastFullDiscoveryAt.get(throttle.key) || 0) < throttle.intervalMs) return [];
              return [{ eids, type, sportId, throttleKey: throttle.key }];
            });
          })
        : [];
    const fullDiscovery = typedWork.length > 0;
    const typedSettled = fullDiscovery
      ? await settleWithConcurrency(
          typedWork,
          async ({ eids, type, sportId }) => {
            const response = await provider.markets(
              { eids, type },
              { priority: discoveryPriority(sportId, lane), source: `${lane}-typed-discovery` },
            );
            return marketRows(response, eventsById);
          },
        )
      : [];
    for (const result of typedSettled) {
      if (result.status === "fulfilled") discovered.push(...result.value);
    }
    const unique = enforceBookmaker2Eligibility(mergeDiscoveredMarkets(discovered));
    // Some vendor market families are omitted from the unfiltered response and
    // appear only in typed fallback responses. Treat an active market from either
    // pass as authoritative evidence that its event is still alive.
    const activeDiscoveredEventIds = new Set(
      unique
        .filter((market) => market.isActive && !market.gameOver)
        .map((market) => Number(market.eventId))
        .filter(Number.isInteger),
    );
    for (const eventId of activeDiscoveredEventIds) {
      lifecycle.clearConfirmed(eventId, "active-vendor-market");
    }
    const fancies = unique.filter(
      (market) => FANCY_MARKET_TYPES.has(market.marketType) && !ownedByBallByBallPoller(market, lane),
    );
    const regularMarkets = unique.filter((market) => !FANCY_MARKET_TYPES.has(market.marketType));
    const changed = unique.filter(
      (market) => discoveryFingerprints.get(market.marketId) !== marketFingerprint(market),
    );
    const changedIds = new Set(changed.map((market) => market.marketId));
    const changedMarkets = unique.filter((market) => changedIds.has(market.marketId));
    const persisted = await retryDeadlock(() =>
      upsertMarkets(changedMarkets.filter((market) => !storedInFancyTable(market))),
    );
    redisStore.invalidateMarkets([...persisted.marketIds, ...persisted.deactivatedMarketIds]);
    const fancyPersisted = await upsertFancies(
      changedMarkets.filter((market) => storedInFancyTable(market) && !ownedByBallByBallPoller(market, lane)),
    );
    redisStore.invalidateMarkets(fancyPersisted.fancyIds);
    // Reconcile every discovered fancy against Redis. Restricting this to changed
    // fingerprints cannot restore a definition after external eviction or expiry.
    // The Redis reconciler only writes when the resulting payload actually differs.
    const redisDefinitions = await redisStore.reconcileFancyDefinitions(fancies);
    const activeRegularIds = regularMarkets
      .filter((market) => market.isActive && !market.gameOver)
      .map((market) => market.marketId);
    const runnerResult = await fetchAndStoreRunners(activeRegularIds);
    const redisRegularIds = new Set([...changedIds, ...(runnerResult.storedMarketIds || [])]);
    const redisRegularMarkets = regularMarkets.filter((market) => redisRegularIds.has(market.marketId));
    const regularDefinitions = await redisStore.reconcileRegularDefinitions(
      await regularMarketsWithRunners(redisRegularMarkets),
    );
    if (persisted.deactivatedMarketIds.length) {
      await unsubscribeEventMarkets(persisted.deactivatedMarketIds);
    }
    const changedEventIds = [
      ...new Set([
        ...(redisDefinitions.changedEventIds || []),
        ...(regularDefinitions.changedEventIds || []),
      ]),
    ];
    await Promise.allSettled(changedEventIds.map((eventId) => publishEventSnapshot(eventId)));
    const seededInitialPrices = await seedInitialMarketPrices(regularMarkets);
    const activeFancies = fancies.filter((fancy) => fancy.isActive && !fancy.gameOver).length;
    for (const market of unique)
      setBounded(discoveryFingerprints, market.marketId, marketFingerprint(market), DISCOVERY_CACHE_LIMIT);
    const completedAt = Date.now();
    for (const event of selectedEvents) lastPrimaryDiscoveryAt.set(`${lane}:${event.sportId}`, completedAt);
    if (fullDiscovery) {
      for (const { throttleKey } of typedWork) lastFullDiscoveryAt.set(throttleKey, completedAt);
    }
    const result = {
      skipped: false,
      lane,
      events: eventIds.length,
      markets: regularMarkets.length,
      fancies: activeFancies,
      sessionRecords: fancies.length,
      fullDiscovery,
      primaryFailedBatches: primarySettled.filter((item) => item.status === "rejected").length,
      typedFailedRequests: typedSettled.filter((item) => item.status === "rejected").length,
      changedDefinitions: changed.length,
      inserted: primaryPersisted.inserted + persisted.inserted,
      updated: persisted.updated,
      deactivated: persisted.deactivatedMarketIds.length,
      fancyInserted: primaryFancyPersisted.inserted + fancyPersisted.inserted,
      fancyUpdated: fancyPersisted.updated,
      fastLineReconciliation,
      missingLineReconciliation,
      redisDefinitions,
      regularDefinitions,
      seededInitialPrices,
      runners: runnerResult,
      subscription: { delegatedToMarketSync: true },
      terminalCleanup,
    };
    state.lastResult = result;
    state.lastCompletedAt = new Date().toISOString();
    logger.info("[MarketDiscovery] completed", result);
    return result;
  } catch (error) {
    state.lastError = error.message;
    state.lastCompletedAt = new Date().toISOString();
    logger.error("[MarketDiscovery] failed", { error: error.message });
    throw error;
  } finally {
    running = false;
    state.running = false;
    drainQueuedDiscovery();
  }
}

async function fetchActiveEventsForMarketDiscovery(lane = "active") {
  const sportIds = csvIntegers("SPORT_IDS", [1, 2, 4]);
  if (!sportIds.length) return [];
  const cachedBySport = await Promise.all(
    sportIds.map((sportId) => redisStore.getDiscoveryEvents(sportId)),
  );
  if (cachedBySport.every((events) => events !== null)) {
    return cachedBySport
      .flat()
      .filter((event) => !event.gameOver && eventInWindow(event, lane))
      .sort((left, right) => left.eventId - right.eventId);
  }
  const [rows] = await getSourcePool().query(
    `SELECT eventid,eventname,sportid,seriesid,open_date,in_play
       FROM t_event
      WHERE isactive=? AND sportid IN (${sportIds.map(() => "?").join(",")})
        AND ${eventWindowSql("t_event", lane)}
      ORDER BY eventid ASC`,
    [true, ...sportIds],
  );
  return rows
    .map((row) => ({
      eventId: Number(row.eventid),
      eventName: String(row.eventname || "").trim(),
      sportId: Number(row.sportid),
      seriesId: Number(row.seriesid),
      openDate: row.open_date,
      inPlay: Boolean(row.in_play),
    }))
    .filter((event) => Number.isInteger(event.eventId) && event.eventName);
}

async function fetchLiveEventsForMarketCleanup() {
  const sportIds = csvIntegers("SPORT_IDS", [1, 2, 4]);
  if (!sportIds.length) return [];
  const cachedBySport = await Promise.all(
    sportIds.map((sportId) => redisStore.getDiscoveryEvents(sportId)),
  );
  if (cachedBySport.every((events) => events !== null)) {
    return cachedBySport
      .flat()
      .filter((event) => event.inPlay === true && event.gameOver !== true)
      .map((event) => ({ ...event, inPlay: true }));
  }
  const settled = await Promise.allSettled(sportIds.map((si) => provider.events({ si, today: 1 })));
  return settled
    .filter((result) => result.status === "fulfilled")
    .map((result) => result.value)
    .flatMap((response) =>
      Array.isArray(response?.data) ? response.data : Array.isArray(response) ? response : [],
    )
    .filter((event) => event?.inPlay === true && event?.gameOver !== true)
    .map((event) => ({
      eventId: Number(event?.eventId ?? event?.id),
      eventName: String(event?.eventName ?? event?.name ?? "").trim(),
      sportId: Number(event?.sportId),
      seriesId: Number(event?.competitionId ?? event?.seriesId),
      openDate: event?.startTime ?? event?.openDate ?? null,
      inPlay: true,
    }))
    .filter((event) => Number.isInteger(event.eventId) && event.eventName);
}

async function syncLiveMarketCleanup() {
  if (liveCleanupRunning || running) {
    return { skipped: true, reason: liveCleanupRunning ? "already-running" : "market-discovery-running" };
  }
  liveCleanupRunning = true;
  try {
    const events = await fetchLiveEventsForMarketCleanup();
    if (!events.length) return { events: 0, inactive: 0, removed: 0 };
    const eventsById = new Map(events.map((event) => [String(event.eventId), event]));
    // Cleanup must also use complete per-event snapshots. A truncated batch could
    // otherwise be mistaken for missing markets and deactivate valid definitions.
    const eventBatchSize = 1;
    const eventBatches = chunks(
      events.map((event) => event.eventId),
      eventBatchSize,
    );
    const settled = await settleWithConcurrency(eventBatches, (eids) =>
      provider.markets({ eids }, { source: "live-cleanup" }),
    );
    const responses = settled.map((result) => (result.status === "fulfilled" ? result.value : null));
    const vendorMarkets = responses.flatMap((response) => marketRows(response, eventsById));
    const validEventIds = eventBatches.flatMap((eids, index) =>
      isMarketSnapshotResponse(responses[index]) ? eids : [],
    );
    const missingLines = await reconcileMissingLineMarkets(validEventIds, vendorMarkets);
    // Live events are active events, so their ball-by-ball rows belong to the dedicated poller;
    // the broad snapshot's stale "inactive" rows would otherwise remove and unsubscribe live balls.
    const inactive = vendorMarkets.filter(
      (market) => (!market.isActive || market.gameOver) && !ownedByBallByBallPoller(market, "active"),
    );
    if (!inactive.length) {
      return { events: events.length, inactive: 0, removed: missingLines.removed, missingLines };
    }
    const unique = [...new Map(inactive.map((market) => [market.marketId, market])).values()];
    const fancies = unique.filter(storedInFancyTable);
    const regular = unique.filter((market) => !storedInFancyTable(market));
    const regularResult = await retryDeadlock(() => upsertMarkets(regular));
    const fancyResult = await upsertFancies(fancies);
    const marketIdsByEvent = new Map();
    for (const market of unique) {
      const eventId = String(market.eventId);
      if (!marketIdsByEvent.has(eventId)) marketIdsByEvent.set(eventId, []);
      marketIdsByEvent.get(eventId).push(market.marketId);
    }
    const removals = await Promise.all(
      [...marketIdsByEvent.entries()].map(([eventId, marketIds]) => redisStore.removeMarkets(eventId, marketIds)),
    );
    const removedCount = removals.reduce((total, removedIds) => total + removedIds.size, 0);
    const marketIds = unique.map((market) => market.marketId);
    redisStore.invalidateMarkets(marketIds);
    // Inactive definitions are rediscovered on every cleanup pass. Only call the
    // vendor for markets this process still tracks as subscribed; otherwise the
    // same inactive IDs create hundreds of duplicate unsubscribe requests.
    const providerUnsubscribe = await unsubscribeEventMarkets(marketIds, {
      trackedOnly: true,
      source: "live-market-cleanup",
    });
    const changedEventIds = [...new Set(unique.map((market) => String(market.eventId)))];
    await Promise.allSettled(changedEventIds.map((eventId) => publishEventSnapshot(eventId)));
    return {
      events: events.length,
      inactive: unique.length,
      deactivated: regularResult.updated + fancyResult.updated,
      removed: removedCount + missingLines.removed,
      providerUnsubscribed: providerUnsubscribe.unsubscribed.length,
      providerUnsubscribeSkipped: providerUnsubscribe.skippedUntracked.length,
      missingLines,
    };
  } finally {
    liveCleanupRunning = false;
    drainQueuedDiscovery();
  }
}

async function syncStoredEventMarkets(lane = "active") {
  const events = await fetchActiveEventsForMarketDiscovery(lane);
  return syncMarketDiscovery(events, lane);
}

async function requestStoredEventMarkets(lane = "active") {
  if (running || liveCleanupRunning) {
    queueDiscoveryLane(lane);
    return { skipped: true, reason: "discovery-busy", rerunQueued: true, queuedLane: lane };
  }
  return syncStoredEventMarkets(lane);
}

async function syncActiveBallByBallDiscovery() {
  if (ballByBallRunning) {
    const skipped = {
      skipped: true,
      reason: "already-running",
      runningMs: ballByBallStartedAt ? Date.now() - ballByBallStartedAt : null,
    };
    return skipped;
  }
  ballByBallRunning = true;
  const startedAt = Date.now();
  ballByBallStartedAt = startedAt;
  ballByBallCycleSequence += 1;
  const cycleId = `${process.pid}-${ballByBallCycleSequence}`;
  try {
    const events = (await fetchActiveEventsForMarketDiscovery("active")).filter(
      (event) => Number(event.sportId) === cricketSportId(),
    );
    const eventsById = new Map(events.map((event) => [String(event.eventId), event]));
    const discovered = [];
    let failedRequests = 0;
    const failedEventIds = new Set();
    const requestSummaries = [];
    const logMarketLimit = 100;
    const eventBatchSize = integer("BALL_BY_BALL_EVENT_BATCH_SIZE", 5, { min: 1, max: 20 });

    // Batches remain sequential: the next vendor request does not start until the
    // previous Ball-by-Ball response has completed.
    for (const eventBatch of chunks(events, eventBatchSize)) {
      const eventIds = eventBatch.map((event) => Number(event.eventId));
      const requestStartedAt = Date.now();
      try {
        const response = await provider.markets(
          { eids: eventIds, type: ["ball-by-ball"] },
          {
            priority: discoveryPriority(eventBatch[0]?.sportId, "active"),
            source: "ball-by-ball",
          },
        );
        const rawRows = Array.isArray(response?.data) ? response.data : Array.isArray(response) ? response : [];
        rawRows.forEach(writeBallByBallDiscoveryLog);
        const parsedRows = marketRows(response, eventsById);
        for (const row of parsedRows) traceDiscoveryRow(row, "ball-by-ball-discovery");
        discovered.push(...parsedRows);
        const activeRows = rawRows.filter((market) => market?.isActive !== false && market?.gameOver !== true);
        const dataAge = providerDataAge(activeRows);
        const dataAgeWarningMs = integer("BALL_BY_BALL_DATA_AGE_WARNING_MS", 5000, { min: 1000 });
        const warningCooldownMs = integer("PROVIDER_WARNING_COOLDOWN_MS", 60000, { min: 1000 });
        if (
          dataAge.maxMs > dataAgeWarningMs &&
          Date.now() - lastBallByBallDataAgeWarningAt >= warningCooldownMs
        ) {
          lastBallByBallDataAgeWarningAt = Date.now();
          logger.warn("[BallByBallDiscovery] active provider data is stale", {
            eventIds,
            ...dataAge,
            thresholdMs: dataAgeWarningMs,
          });
        }
        const summary = {
          cycleId,
          eventIds,
          durationMs: Date.now() - requestStartedAt,
          received: rawRows.length,
          parsed: parsedRows.length,
          active: activeRows.length,
          inactive: rawRows.filter((market) => market?.isActive === false).length,
          gameOver: rawRows.filter((market) => market?.gameOver === true).length,
          providerDataAge: dataAge,
          activeMarkets: activeRows.slice(0, logMarketLimit).map((market) => ({
            id: market?.id,
            name: market?.name,
            ballLine: market?.ballLine,
            status: market?.status ?? market?.sb ?? null,
            updatedAt: market?.updatedAt ?? null,
          })),
          activeMarketsTruncated: activeRows.length > logMarketLimit,
        };
        requestSummaries.push(summary);
      } catch (error) {
        failedRequests += 1;
        eventIds.forEach((id) => failedEventIds.add(String(id)));
        logger.error("[BallByBallDiscovery] vendor request failed", {
          eventIds,
          error: error.message,
        });
      }
    }

    const fancies = mergeDiscoveredMarkets(discovered).filter(
      (market) => market.marketType === "ball-by-ball",
    );
    const selectedEventIds = new Set(events.map((event) => String(event.eventId)));
    for (const eventId of ballByBallActiveSnapshots.keys()) {
      if (!selectedEventIds.has(eventId)) ballByBallActiveSnapshots.delete(eventId);
    }

    const fanciesByEvent = new Map();
    for (const fancy of fancies) {
      const eventId = String(fancy.eventId);
      if (!fanciesByEvent.has(eventId)) fanciesByEvent.set(eventId, []);
      fanciesByEvent.get(eventId).push(fancy);
    }

    const changedFancies = [];
    const explicitlyDeactivatedIds = [];
    let activeMarkets = 0;
    let unchangedMarkets = 0;
    for (const event of events) {
      const eventId = String(event.eventId);
      const previousSnapshot = ballByBallActiveSnapshots.get(eventId);
      const eventMarkets = fanciesByEvent.get(eventId) || [];
      const delta = ballByBallSnapshotDelta(eventMarkets, previousSnapshot);
      ballByBallActiveSnapshots.set(eventId, delta.nextSnapshot);
      const deactivated = new Set(delta.explicitlyDeactivated);
      for (const market of delta.changed) {
        const marketId = String(market.marketId);
        marketTrace.trace(
          "discovery.decision",
          {
            eventId,
            marketId,
            cycleId,
            decision: deactivated.has(marketId) ? "deactivate" : previousSnapshot?.has(marketId) ? "changed" : "new",
            isActive: market.isActive,
            gameOver: market.gameOver,
            recalled: market.recalled,
            status: market.status ?? null,
          },
          { marketType: "ball-by-ball" },
        );
      }
      // Vendor snapshots intermittently omit active rows; they are retained, but the gap is
      // worth seeing next to the socket timeline. A failed request is not an omission.
      if (previousSnapshot && !failedEventIds.has(eventId)) {
        const present = new Set(eventMarkets.map((market) => String(market.marketId)));
        for (const marketId of previousSnapshot.keys()) {
          if (present.has(marketId)) continue;
          marketTrace.traceThrottled(
            "discovery.omitted",
            { eventId, marketId, cycleId, retained: true, source: "ball-by-ball-discovery" },
            "absent-from-response",
            { marketType: "ball-by-ball" },
          );
        }
      }
      changedFancies.push(...delta.changed);
      explicitlyDeactivatedIds.push(...delta.explicitlyDeactivated);
      activeMarkets += delta.active;
      unchangedMarkets += delta.unchanged;
    }

    const persisted = changedFancies.length
      ? await upsertFancies(changedFancies)
      : { inserted: 0, updated: 0, fancyIds: [], deactivatedFancyIds: [] };
    if (persisted.fancyIds.length) redisStore.invalidateMarkets(persisted.fancyIds);
    const redisDefinitions = changedFancies.length
      ? await redisStore.reconcileFancyDefinitions(changedFancies)
      : { events: 0, added: 0, removed: 0, changedEventIds: [] };
    await Promise.allSettled(
      (redisDefinitions.changedEventIds || []).map((eventId) => publishEventSnapshot(eventId)),
    );
    const subscribedIds = new Set(websocket.getSubscribedMarketIds().map(String));
    const pendingSubscriptions = changedFancies
      .filter((market) => market.isActive && !market.gameOver)
      .map((market) => String(market.marketId))
      .filter((marketId) => !subscribedIds.has(marketId) && !isMarketSuppressed(marketId));
    const subscriptionBatchSize = integer("PROVIDER_SUBSCRIPTION_BATCH_SIZE", 5, { min: 1, max: 20 });
    let newlySubscribed = 0;
    let locallyAttached = 0;
    let providerSkipped = 0;
    let failedSubscriptionBatches = 0;
    // Keep immediate subscriptions sequential as well. The normal five-second
    // reconciler remains the retry/safety net for any failed batch.
    for (const batch of chunks(pendingSubscriptions, subscriptionBatchSize)) {
      try {
        const acknowledgement = await subscribeMarkets(batch, { scheduleRetry: false });
        newlySubscribed += acknowledgement.subscribed.length;
        locallyAttached += acknowledgement.attached.length;
        providerSkipped += acknowledgement.skipped.length;
      } catch (error) {
        failedSubscriptionBatches += 1;
        logger.error("[BallByBallDiscovery] immediate subscription failed", {
          marketIds: batch,
          error: error.message,
        });
      }
    }
    const result = {
      cycleId,
      skipped: false,
      events: events.length,
      markets: fancies.length,
      activeMarkets,
      changedMarkets: changedFancies.length,
      unchangedMarkets,
      explicitlyDeactivated: explicitlyDeactivatedIds.length,
      unchanged: changedFancies.length === 0,
      failedRequests,
      inserted: persisted.inserted,
      updated: persisted.updated,
      subscriptionRequested: pendingSubscriptions.length,
      newlySubscribed,
      locallyAttached,
      providerSkipped,
      failedSubscriptionBatches,
      requestBatchSize: eventBatchSize,
      requests: requestSummaries.map(({ eventIds, durationMs, received, parsed, active, providerDataAge }) => ({
        eventIds,
        durationMs,
        received,
        parsed,
        active,
        providerDataAge,
      })),
      durationMs: Date.now() - startedAt,
    };
    state.ballByBall = result;
    logger.info("[BallByBallDiscovery] completed", result);
    return result;
  } catch (error) {
    throw error;
  } finally {
    ballByBallRunning = false;
    ballByBallStartedAt = 0;
  }
}

function isClosedLineMarket(market) {
  return inactiveLineMarkets([market]).length > 0;
}

// Polls prices for active line markets in a loop of its own. Doing this inside the discovery
// cycle made every cycle take (active line markets x provider request spacing), and a closed
// market was only noticed once the previous cycle's price calls had finished.
async function refreshLineMarketPrices(now = Date.now()) {
  if (linePriceRefreshRunning) return { skipped: true, reason: "already-running" };
  linePriceRefreshRunning = true;
  try {
    const seen = [];
    for (const [marketId, entry] of activeLineMarkets) {
      if (now - entry.seenAt > LINE_PRICE_SEEN_TTL_MS) activeLineMarkets.delete(marketId);
      else seen.push(entry.market);
    }
    // Discovery can keep reporting a finished line active for minutes; the socket's terminal
    // and unavailable markers are authoritative, so those lines are not polled for prices.
    const blocked = seen.length
      ? await redisStore.blockedLineMarketIds(seen.map((market) => market.eventId))
      : new Set();
    const markets = seen.filter((market) => !blocked.has(String(market.marketId)));
    if (!markets.length) return { requested: 0, seeded: 0, failed: 0, eventIds: [], blocked: blocked.size };
    const prices = await seedInitialMarketPrices(markets);
    await Promise.allSettled((prices.eventIds || []).map((eventId) => publishEventSnapshot(eventId)));
    return prices;
  } catch (error) {
    logger.error("[LineMarketPrices] refresh failed", { error: error.message });
    return { requested: 0, seeded: 0, failed: 0, eventIds: [], error: error.message };
  } finally {
    linePriceRefreshRunning = false;
  }
}

function startLinePriceRefresh() {
  let stopped = false;
  let timer;
  const delayMs = () => integer("LINE_MARKET_PRICE_REFRESH_MS", 2000, { min: 500, max: 60000 });
  const schedule = () => {
    if (stopped) return;
    timer = setTimeout(async () => {
      await refreshLineMarketPrices();
      schedule();
    }, delayMs());
    timer.unref?.();
  };
  schedule();
  return {
    stop: () => {
      stopped = true;
      clearTimeout(timer);
    },
  };
}

async function syncActiveLineMarketDiscovery() {
  if (lineMarketRunning) return { skipped: true, reason: "already-running" };
  lineMarketRunning = true;
  const startedAt = Date.now();
  try {
    const events = (await fetchActiveEventsForMarketDiscovery("active")).filter(
      (event) => Number(event.sportId) === cricketSportId(),
    );
    const eventsById = new Map(events.map((event) => [String(event.eventId), event]));
    const result = { events: events.length, markets: 0, changed: 0, failedRequests: 0, failedSubscriptions: 0 };
    // Vendor reads are cheap, so every batch is requested together. A market that closed is
    // then visible after one round trip instead of after the batches before it have finished.
    const fetched = await Promise.all(
      lineMarketEventBatches(events).map(async (eventBatch) => {
        const eventIds = eventBatch.map((event) => Number(event.eventId));
        try {
          const response = await provider.markets(
            { eids: eventIds, type: ["line-market"] },
            { priority: discoveryPriority(eventBatch[0]?.sportId, "active"), source: "line-market" },
          );
          const parsedMarkets = marketRows(response, eventsById);
          const markets = mergeDiscoveredMarkets(parsedMarkets).filter(
            (market) => market.marketType === "line-market",
          );
          for (const market of markets) traceDiscoveryRow(market, "line-market-discovery");
          return { eventIds, markets };
        } catch (error) {
          result.failedRequests += 1;
          logger.error("[LineMarketDiscovery] event batch sync failed", { eventIds, error: error.message });
          return null;
        }
      }),
    );
    const seenAt = Date.now();
    const isChanged = (market) => lineMarketFingerprints.get(String(market.marketId)) !== marketFingerprint(market);

    // Pass 1, removals only: closed markets leave Redis and frontends before any slower
    // work (runner lookups, price seeding, subscriptions) for any batch.
    for (const batch of fetched) {
      if (!batch) continue;
      for (const market of batch.markets) {
        if (isClosedLineMarket(market)) activeLineMarkets.delete(String(market.marketId));
        else activeLineMarkets.set(String(market.marketId), { market, seenAt });
      }
      const closing = batch.markets.filter((market) => isClosedLineMarket(market) && isChanged(market));
      for (const market of closing) {
        marketTrace.trace(
          "discovery.decision",
          {
            eventId: market.eventId,
            marketId: market.marketId,
            decision: "retire",
            isActive: market.isActive,
            gameOver: market.gameOver,
            status: market.status ?? null,
          },
          { marketType: "line-market" },
        );
      }
      if (!closing.length) continue;
      try {
        await reconcileInactiveLineMarkets(closing, { unsubscribe: false });
        for (const market of closing) {
          setBounded(lineMarketFingerprints, String(market.marketId), marketFingerprint(market), DISCOVERY_CACHE_LIMIT);
        }
        result.changed += closing.length;
        result.retired = (result.retired || 0) + closing.length;
      } catch (error) {
        result.failedRequests += 1;
        logger.error("[LineMarketDiscovery] removal failed", {
          eventIds: batch.eventIds,
          marketIds: closing.map((market) => market.marketId),
          error: error.message,
        });
      }
    }

    // Pass 2: additions and updates. Batches stay sequential so a large response cannot
    // create overlapping persistence, Redis reconciliation, or subscription work.
    const inactiveIds = [];
    for (const batch of fetched) {
      if (!batch) continue;
      const { eventIds, markets } = batch;
      try {
        const changed = markets.filter(isChanged);
        for (const market of changed) {
          if (isClosedLineMarket(market)) continue;
          marketTrace.trace(
            "discovery.decision",
            {
              eventId: market.eventId,
              marketId: market.marketId,
              decision: lineMarketFingerprints.has(String(market.marketId)) ? "changed" : "new",
              isActive: market.isActive,
              gameOver: market.gameOver,
              status: market.status ?? null,
            },
            { marketType: "line-market" },
          );
        }
        const persisted = await upsertFancies(changed);
        redisStore.invalidateMarkets(persisted.fancyIds);
        const active = markets.filter((market) => market.isActive && !market.gameOver);
        await fetchAndStoreRunners(active.map((market) => market.marketId));
        // Only never-priced markets are seeded here; the refresh loop keeps the rest current.
        const prices = await seedInitialMarketPrices(active, { refreshLines: false });
        const definitions = await redisStore.reconcileRegularDefinitions(
          await regularMarketsWithRunners(markets),
        );
        inactiveIds.push(...inactiveLineMarkets(markets).map((market) => market.marketId));
        const changedEventIds = [...new Set([
          ...(definitions.changedEventIds || []).map(String),
          ...(prices.eventIds || []).map(String),
        ])];
        await Promise.all(changedEventIds.map((eventId) => publishEventSnapshot(eventId)));
        const subscribed = new Set(websocket.getSubscribedMarketIds().map(String));
        const pending = active.map((market) => String(market.marketId)).filter(
          (id) => !subscribed.has(id) && !isMarketSuppressed(id),
        );
        for (const batchIds of chunks(pending, integer("PROVIDER_SUBSCRIPTION_BATCH_SIZE", 5, { min: 1, max: 20 }))) {
          try {
            await subscribeMarkets(batchIds, { scheduleRetry: false });
          } catch (error) {
            result.failedSubscriptions += 1;
            logger.error("[LineMarketDiscovery] immediate subscription failed", { marketIds: batchIds, error: error.message });
          }
        }
        // Commit fingerprints only after persistence and reconciliation succeed.
        // Missing rows are retained: omission is not evidence of a closed market.
        for (const market of changed) {
          setBounded(lineMarketFingerprints, String(market.marketId), marketFingerprint(market), DISCOVERY_CACHE_LIMIT);
        }
        result.markets += markets.length;
        result.changed += changed.length;
        result.priceSnapshots = (result.priceSnapshots || 0) + prices.seeded;
      } catch (error) {
        result.failedRequests += 1;
        logger.error("[LineMarketDiscovery] event batch sync failed", { eventIds, error: error.message });
      }
    }
    // The vendor unsubscribe is slow (over a second) and only cleans up provider state, so it
    // never holds up the next cycle. Markets are dropped locally first, so an overlapping call
    // for the same ids finds nothing tracked and sends nothing.
    if (inactiveIds.length) {
      void unsubscribeEventMarkets(inactiveIds, { trackedOnly: true, source: "line-market-discovery" }).catch(
        (error) =>
          logger.error("[LineMarketDiscovery] unsubscribe failed", { marketIds: inactiveIds, error: error.message }),
      );
    }
    result.durationMs = Date.now() - startedAt;
    logger.info("[LineMarketDiscovery] completed", result);
    return result;
  } finally {
    lineMarketRunning = false;
  }
}

function startMarketDiscoverySync() {
  const { expression } = cronConfig.marketDiscovery;
  const discoveryTask = cron.schedule(expression, () => {
    void requestStoredEventMarkets("active").catch(() => {});
  });
  const futureTask = cron.schedule(cronConfig.futureMarketDiscovery.expression, () => {
    void requestStoredEventMarkets("future").catch(() => {});
  });
  const ballByBallTask = cron.schedule(cronConfig.ballByBallDiscovery.expression, () => {
    void syncActiveBallByBallDiscovery().catch((error) =>
      logger.error("[BallByBallDiscovery] failed", { error: error.message }),
    );
  });
  const cleanupTask = cron.schedule(cronConfig.liveMarketCleanup.expression, () => {
    void syncLiveMarketCleanup().catch((error) =>
      logger.error("[LiveMarketCleanup] failed", { error: error.message }),
    );
  });
  const lineMarketTask = cron.schedule(cronConfig.lineMarketDiscovery.expression, () => {
    void syncActiveLineMarketDiscovery().catch((error) =>
      logger.error("[LineMarketDiscovery] failed", { error: error.message }),
    );
  });
  const linePriceRefresh = startLinePriceRefresh();
  logger.info("[LineMarketDiscovery] scheduled", {
    expression: cronConfig.lineMarketDiscovery.expression,
    synchronous: true,
  });
  logger.info("[MarketDiscovery] scheduled", { expression });
  logger.info("[LiveMarketCleanup] scheduled", { expression: cronConfig.liveMarketCleanup.expression });
  logger.info("[MarketDiscovery] future lane scheduled", {
    expression: cronConfig.futureMarketDiscovery.expression,
  });
  logger.info("[BallByBallDiscovery] scheduled", {
    expression: cronConfig.ballByBallDiscovery.expression,
    synchronous: true,
  });
  setImmediate(() => void requestStoredEventMarkets("active").catch(() => {}));
  return {
    stop: () => {
      discoveryTask.stop();
      futureTask.stop();
      ballByBallTask.stop();
      lineMarketTask.stop();
      linePriceRefresh.stop();
      cleanupTask.stop();
    },
  };
}

function getMarketDiscoveryStatus() {
  return { ...state };
}

module.exports = {
  MARKET_TYPES,
  REGULAR_MARKET_TYPES,
  FANCY_MARKET_TYPES,
  FANCY_MARKET_REQUESTS,
  marketRows,
  isMarketSnapshotResponse,
  inferredMarketType,
  fallbackMarketName,
  isGenericFancyName,
  mergeDiscoveredMarkets,
  oddsType,
  storedInFancyTable,
  terminalPrimaryMarketIds,
  primaryMarketLifecycle,
  upsertMarkets,
  upsertFancies,
  fetchAndStoreRunners,
  bookmaker2BaseMarketId,
  runnerSourceMarketId,
  runnerLookupMarketIds,
  enforceBookmaker2Eligibility,
  regularMarketsWithRunners,
  seedInitialMarketPrices,
  isSeedableRegularMarket,
  inactiveLineMarkets,
  missingLineMarketIds,
  discoveryEventBatchSize,
  lineMarketEventBatches,
  prioritizedDiscoveryEvents,
  discoveryEventBatches,
  typedDiscoveryRequests,
  isBallByBallDiscoveryRequest,
  typedDiscoveryThrottle,
  ballByBallSnapshotDelta,
  ownedByBallByBallPoller,
  providerDataAge,
  discoveryPriority,
  nextDiscoveryLane,
  reconcileMissingLineMarkets,
  fetchActiveEventsForMarketDiscovery,
  fetchLiveEventsForMarketCleanup,
  syncLiveMarketCleanup,
  syncMarketDiscovery,
  syncStoredEventMarkets,
  syncActiveBallByBallDiscovery,
  refreshLineMarketPrices,
  reconcileInactiveLineMarkets,
  syncActiveLineMarketDiscovery,
  startMarketDiscoverySync,
  getMarketDiscoveryStatus,
};
