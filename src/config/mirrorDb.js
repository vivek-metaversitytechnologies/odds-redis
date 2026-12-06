// Mirror databases: every write committed to the source database is replayed on each client
// database (top6060 through MIRROR_DB_*, more named in MIRROR_EXTRA_DATABASES) of the same tables. The source database stays authoritative for every read and
// decision; the mirror only follows. Committed statements are formatted to plain SQL and
// appended to a Redis outbox, and a single worker applies them to the mirror in order, so a
// mirror outage never blocks or fails a source write — its statements wait in the outbox.
// Each client database has its own outbox, worker, lock and counters, so one client's outage
// never delays another.
const crypto = require("node:crypto");
const mysql = require("mysql2/promise");
const { format } = require("mysql2");
const mysqlTypeCast = require("./mysqlTypeCast");
const { integer, boolean, mysqlSsl } = require("./env");
const logger = require("../utils/logger");

const STATE = Symbol("mirrorState");
const WRITE_STATEMENT = /^(INSERT|UPDATE|DELETE|REPLACE)\b/i;
// Auto-increment ids differ between the two databases; such statements need a natural-key
// counterpart supplied through queryWithMirror.
const PRIMARY_KEY_PREDICATE = /\b(WHERE|AND|OR)\s+(`?\w+`?\.)?`?id`?\s*(=|IN\s*\()/i;
// Errors caused by the statement's data. Anything else (connection, lock, missing table or
// column) is retried in place so the outbox order is kept and the backlog stays visible.
const DATA_ERRORS = new Set([
  "ER_DUP_ENTRY",
  "ER_DATA_TOO_LONG",
  "ER_TRUNCATED_WRONG_VALUE",
  "ER_TRUNCATED_WRONG_VALUE_FOR_FIELD",
  "ER_WARN_DATA_OUT_OF_RANGE",
  "ER_DATA_OUT_OF_RANGE",
  "ER_BAD_NULL_ERROR",
  "ER_NO_DEFAULT_FOR_FIELD",
  "ER_PARSE_ERROR",
  "ER_WRONG_VALUE_COUNT_ON_ROW",
  "ER_NO_REFERENCED_ROW_2",
  "ER_ROW_IS_REFERENCED_2",
  "ER_CHECK_CONSTRAINT_VIOLATED",
]);
const DEAD_LETTER_LIMIT = 1000;
const APPLY_QUERY_BYTES = 1024 * 1024;

const PRIMARY = "MIRROR_DB";

// Rows a client database must never hold, per database name. ROW_FILTERS keep them out of its
// outbox; EXCLUSIONS ([table, condition on alias t]) delete any that still arrive, e.g. through the
// one-row INSERT ... SELECT result statements, which are not filtered.
const footballTennis = (row) => ["1", "2"].includes(String(row.sportid));
const matchOddsOrBm2 = (row) =>
  String(row.marketname ?? "").trim().toLowerCase() === "match odds" || /-BM2$/i.test(String(row.marketid ?? ""));
const ROW_FILTERS = {
  testant: {
    t_event: footballTennis,
    t_series: footballTennis,
    t_matchfancy: footballTennis,
    t_market: (row) => footballTennis(row) || matchOddsOrBm2(row),
    // Runner rows carry no sport or name: their market's exclusion is remembered when it is filtered.
    t_selectionid: (row, excludedMarkets) => matchOddsOrBm2(row) || excludedMarkets.has(String(row.marketid)),
  },
};
const EXCLUDED_MARKETS_LIMIT = 100000;
const BULK_INSERT = /^\s*INSERT\s+INTO\s+`?(\w+)`?\s*\(([^)]*)\)\s*VALUES\s*\?/i;

const FOOTBALL_TENNIS = "t.sportid IN ('1','2')";
// Match Odds, and every Bookmaker2 market (its ids end in -BM2, whatever its name).
const MATCH_ODDS_BM2 = "TRIM(t.marketname)='Match Odds' OR t.marketid LIKE '%-BM2'";
const EXCLUSIONS = {
  // testant: cricket only, without Match Odds or Bookmaker2.
  testant: [
    ["t_event", FOOTBALL_TENNIS],
    ["t_series", FOOTBALL_TENNIS],
    ["t_market", `${FOOTBALL_TENNIS} OR ${MATCH_ODDS_BM2}`],
    // Runners of excluded markets, which are gone by now.
    ["t_selectionid", "NOT EXISTS (SELECT 1 FROM t_market m WHERE m.marketid=t.marketid)"],
    ["t_matchfancy", FOOTBALL_TENNIS],
    ["t_fancyresult", FOOTBALL_TENNIS],
    ["t_matchresult", `${FOOTBALL_TENNIS} OR ${MATCH_ODDS_BM2}`],
    ["t_matchabondendtie", `${FOOTBALL_TENNIS} OR ${MATCH_ODDS_BM2}`],
  ],
};

const targets = new Map();

// Per-database runtime state. A target is "MIRROR_DB" (top6060) or an extra database's name.
function target(prefix) {
  if (!targets.has(prefix)) {
    targets.set(prefix, {
      pool: undefined,
      timer: undefined,
      running: false,
      lockToken: undefined,
      // false until the first batch has swept every row, not just the batch's own, for exclusions.
      swept: false,
      excludedMarkets: new Set(),
      // Outbox pushes run in order per database, and in parallel across databases.
      recording: Promise.resolve(),
      stats: {
        recorded: 0,
        applied: 0,
        deadLettered: 0,
        dropped: 0,
        lost: 0,
        refused: 0,
        excluded: 0,
        withheld: 0,
        lastAppliedAt: null,
        lastError: null,
        lastErrorAt: null,
      },
    });
  }
  return targets.get(prefix);
}

// The enabled client databases, top6060 (MIRROR_DB) first. Extra databases live on the
// MIRROR_DB server and share its connection settings; only the database name differs.
function mirrorTargets() {
  if (!boolean("MIRROR_DB_ENABLED", false) || !process.env.MIRROR_DB_HOST) return [];
  const extra = String(process.env.MIRROR_EXTRA_DATABASES || "")
    .split(",")
    .map((name) => name.trim())
    .filter((name) => name && name !== process.env.MIRROR_DB_DATABASE);
  return [...new Set([PRIMARY, ...extra])];
}

function mirrorEnabled() {
  return mirrorTargets().length > 0;
}

function databaseName(prefix = PRIMARY) {
  return prefix === PRIMARY ? process.env.MIRROR_DB_DATABASE : prefix;
}

// top6060 keeps MIRROR_OUTBOX_KEY, which prod pins to its pre-rename queue.
function outboxKey(prefix = PRIMARY) {
  const pinned = prefix === PRIMARY ? process.env.MIRROR_OUTBOX_KEY : null;
  return pinned || `Mirror-Outbox-Rs:${databaseName(prefix) || "mirror"}`;
}

function getMirrorPool(prefix = PRIMARY) {
  const state = target(prefix);
  if (state.pool) return state.pool;
  state.pool = mysql.createPool({
    host: process.env.MIRROR_DB_HOST,
    port: Number(process.env.MIRROR_DB_PORT || 3306),
    user: process.env.MIRROR_DB_USERNAME,
    password: process.env.MIRROR_DB_PASSWORD,
    database: databaseName(prefix),
    waitForConnections: true,
    connectionLimit: Number(process.env.MIRROR_DB_CONNECTION_LIMIT || 4),
    queueLimit: 0,
    // Outbox statements are already formatted and escaped; batching them into one query saves
    // a network round trip per statement to the remote mirror.
    multipleStatements: true,
    dateStrings: true,
    typeCast: mysqlTypeCast,
    // A mirror reached over the internet (e.g. Azure Database for MySQL) should be encrypted.
    ...mysqlSsl("MIRROR_DB"),
  });
  return state.pool;
}

function sqlText(sql) {
  return typeof sql === "string" ? sql : sql?.sql;
}

function isWrite(sql) {
  const text = sqlText(sql);
  return typeof text === "string" && WRITE_STATEMENT.test(text.replace(/^(\s|\/\*[\s\S]*?\*\/)+/, ""));
}

// Formatted with the same escaping and local timezone mysql2 uses for the source pool, so
// Date parameters reach both databases as the same DATETIME text.
function formatStatement(sql, values) {
  const text = sqlText(sql);
  if (PRIMARY_KEY_PREDICATE.test(text)) {
    for (const prefix of mirrorTargets()) target(prefix).stats.refused += 1;
    logger.error("[Mirror] statement filters on the source auto-increment id and was not mirrored", {
      sql: text.slice(0, 300),
    });
    return null;
  }
  return format(text, values ?? (typeof sql === "object" ? sql.values : undefined));
}

// Queues the statements on every enabled client database, or on `prefixes` alone. A statement is
// SQL text, or a function giving each database its own text (null: nothing to send it).
function record(statements, prefixes = mirrorTargets()) {
  if (!statements.length) return;
  const at = new Date().toISOString();
  for (const prefix of prefixes) {
    const sql = statements.map((statement) => (typeof statement === "function" ? statement(prefix) : statement));
    if (!sql.some(Boolean)) continue;
    const entry = JSON.stringify({ at, sql: sql.filter(Boolean) });
    const state = target(prefix);
    const { stats } = state;
    stats.recorded += 1;
    state.recording = state.recording
      .then(() => pushEntry(prefix, entry))
      .catch((error) => {
        stats.lost += 1;
        stats.lastError = `outbox write failed: ${error.message}`;
        stats.lastErrorAt = new Date().toISOString();
        logger.error("[Mirror] outbox write failed; the mirror misses this write", {
          database: databaseName(prefix),
          error: error.message,
          statements: statements.length,
        });
      });
  }
}

async function pushEntry(prefix, entry) {
  const redis = await require("./redis").getRedisClient();
  if (!redis?.isOpen) throw new Error("Redis unavailable");
  const { stats } = target(prefix);
  const key = outboxKey(prefix);
  const max = integer("MIRROR_OUTBOX_MAX_ENTRIES", 200000, { min: 1000 });
  const maxBytes = integer("MIRROR_OUTBOX_MAX_BYTES", 5 * 1024 * 1024, { min: 0 });
  // Sent together, so a push costs one round trip to Redis. The size is estimated from a sample
  // of elements, so it stays cheap on a long list; a failed estimate only skips the byte cap.
  const [length, bytes] = await Promise.all([
    redis.rPush(key, entry),
    maxBytes ? redis.memoryUsage(key).catch(() => null) : null,
  ]);
  if (length > max) {
    await redis.lTrim(key, -max, -1);
    stats.dropped += length - max;
    logger.error("[Mirror] outbox full; oldest entries dropped", { key, dropped: length - max, max });
    return;
  }
  await capOutboxBytes(redis, key, length, bytes, maxBytes, stats);
}

// The outbox shares Redis with the live odds data. Unbounded during a mirror outage, it filled
// the instance, Redis evicted the odds keys and refused every write. Kept under a byte budget,
// an outage costs the mirror its oldest writes instead.
async function capOutboxBytes(redis, key, length, bytes, maxBytes, stats) {
  if (!maxBytes || !bytes || bytes <= maxBytes) return;
  const dropped = length - Math.floor((length * maxBytes) / bytes);
  if (dropped <= 0) return;
  await redis.lTrim(key, dropped, -1);
  stats.dropped += dropped;
  logger.error("[Mirror] outbox over its byte budget; oldest entries dropped", {
    key,
    dropped,
    bytes,
    maxBytes,
  });
}

function capture(state, sql, values) {
  if (state.skipNext) {
    state.skipNext = false;
    return;
  }
  if (!isWrite(sql)) return;
  const statement = formatStatement(sql, values);
  if (!statement) return;
  const item = perDatabase(sql, values ?? (typeof sql === "object" ? sql.values : undefined), statement);
  if (state.inTransaction) state.buffer.push(item);
  else record([item]);
}

// A bulk upsert (INSERT INTO t (cols) VALUES ?) on a table a client database filters becomes a
// function giving that database only the rows it may hold; everything else is sent as is.
function perDatabase(sql, values, statement) {
  const match = BULK_INSERT.exec(sqlText(sql));
  const rows = values?.[0];
  if (!match || !Array.isArray(rows)) return statement;
  const table = match[1].toLowerCase();
  if (!Object.values(ROW_FILTERS).some((filters) => filters[table])) return statement;
  const columns = match[2].split(",").map((column) => column.trim().replace(/`/g, "").toLowerCase());
  return (prefix) => {
    const excluded = ROW_FILTERS[databaseName(prefix)]?.[table];
    if (!excluded) return statement;
    const state = target(prefix);
    const kept = rows.filter((values) => {
      const row = Object.fromEntries(columns.map((column, index) => [column, values[index]]));
      if (!excluded(row, state.excludedMarkets)) return true;
      if (table === "t_market") rememberExcludedMarket(state.excludedMarkets, String(row.marketid));
      return false;
    });
    state.stats.withheld += rows.length - kept.length;
    if (kept.length === rows.length) return statement;
    return kept.length ? format(sqlText(sql), [kept, ...values.slice(1)]) : null;
  };
}

function rememberExcludedMarket(markets, marketId) {
  markets.delete(marketId);
  markets.add(marketId);
  if (markets.size > EXCLUDED_MARKETS_LIMIT) markets.delete(markets.values().next().value);
}

function wrapConnection(connection) {
  const state = { inTransaction: false, buffer: [], skipNext: false };
  const reset = () => {
    state.inTransaction = false;
    state.buffer = [];
    state.skipNext = false;
  };
  const methods = {
    async query(sql, values) {
      const result = await connection.query(sql, values);
      capture(state, sql, values);
      return result;
    },
    async execute(sql, values) {
      const result = await connection.execute(sql, values);
      capture(state, sql, values);
      return result;
    },
    async beginTransaction() {
      reset();
      const result = await connection.beginTransaction();
      state.inTransaction = true;
      return result;
    },
    async commit() {
      const result = await connection.commit();
      const statements = state.buffer;
      reset();
      record(statements);
      return result;
    },
    async rollback() {
      reset();
      return connection.rollback();
    },
    release() {
      reset();
      return connection.release();
    },
  };
  return new Proxy(connection, {
    get(target, property) {
      if (property === STATE) return state;
      if (Object.hasOwn(methods, property)) return methods[property];
      const value = Reflect.get(target, property);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
}

function wrapPool(source) {
  const state = { inTransaction: false, buffer: [], skipNext: false };
  const methods = {
    async query(sql, values) {
      const result = await source.query(sql, values);
      capture(state, sql, values);
      return result;
    },
    async execute(sql, values) {
      const result = await source.execute(sql, values);
      capture(state, sql, values);
      return result;
    },
    async getConnection() {
      return wrapConnection(await source.getConnection());
    },
  };
  return new Proxy(source, {
    get(target, property) {
      if (Object.hasOwn(methods, property)) return methods[property];
      const value = Reflect.get(target, property);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
}

// Runs `sql` on the source and mirrors `mirrorSql` in its place. For statements that must
// address source rows by their auto-increment id; the mirror copy uses the natural key.
async function queryWithMirror(connection, sql, params, mirrorSql, mirrorParams) {
  const state = connection?.[STATE];
  if (!state) return connection.query(sql, params);
  state.skipNext = true;
  let result;
  try {
    result = await connection.query(sql, params);
  } finally {
    state.skipNext = false;
  }
  const statement = format(mirrorSql, mirrorParams);
  if (state.inTransaction) state.buffer.push(statement);
  else record([statement]);
  return result;
}

// Queues a statement for the mirrors alone (or for the one named by `prefix`), to restore rows
// the source already holds but a mirror never received (written before mirroring began, or an
// outbox entry that was lost).
function queueForMirror(sql, values, prefix) {
  record([format(sql, values)], prefix ? [prefix] : undefined);
}

// Runs a write on the source only, for source-only tables the mirror schema does not have. A
// missing mirror table is retried in place, so mirroring such a write would stall the outbox.
async function querySourceOnly(connection, sql, params) {
  const state = connection?.[STATE];
  if (!state) return connection.query(sql, params);
  state.skipNext = true;
  try {
    return await connection.query(sql, params);
  } finally {
    state.skipNext = false;
  }
}

function deadLetterable(error) {
  return DATA_ERRORS.has(error?.code);
}

function statementQueries(statements) {
  const queries = [];
  let current = [];
  let size = 0;
  for (const statement of statements) {
    if (current.length && size + statement.length > APPLY_QUERY_BYTES) {
      queries.push(current.join(";\n"));
      current = [];
      size = 0;
    }
    current.push(statement);
    size += statement.length + 2;
  }
  if (current.length) queries.push(current.join(";\n"));
  return queries;
}

// Entries are applied in one transaction, so a failure leaves none of them on the mirror.
async function applyEntries(prefix, entries) {
  const state = target(prefix);
  const exclusions = EXCLUSIONS[databaseName(prefix)];
  const connection = await getMirrorPool(prefix).getConnection();
  try {
    await connection.beginTransaction();
    try {
      const floors = exclusions && (await idFloors(connection, exclusions, state.swept));
      for (const query of statementQueries(entries.flatMap((entry) => entry.sql))) await connection.query(query);
      const removed = exclusions ? await removeExcluded(connection, exclusions, floors) : 0;
      await connection.commit();
      state.stats.excluded += removed;
      if (exclusions) state.swept = true;
    } catch (error) {
      await connection.rollback().catch(() => {});
      throw error;
    }
  } finally {
    connection.release();
  }
}

// New rows get ids above the table's current maximum, so only those can need removing. Before the
// first sweep every row is checked, which also clears rows written before an exclusion existed.
async function idFloors(connection, exclusions, swept) {
  if (!swept) return exclusions.map(() => 0);
  const columns = exclusions.map(([table], index) => `(SELECT COALESCE(MAX(id),0) FROM ${table}) AS f${index}`);
  const [[row]] = await connection.query(`SELECT ${columns.join(",")}`);
  return exclusions.map((_, index) => Number(row[`f${index}`]));
}

// Same transaction as the batch, so the client never sees an excluded row.
async function removeExcluded(connection, exclusions, floors) {
  let removed = 0;
  for (const [index, [table, condition]] of exclusions.entries()) {
    const sql = `DELETE t FROM ${table} t WHERE t.id>? AND (${condition})`;
    const [result] = await connection.query(sql, [floors[index]]);
    removed += result?.affectedRows || 0;
  }
  return removed;
}

// A single worker must own the outbox: a second process popping entries could skip one
// that was never applied (e.g. two processes overlapping during a PM2 restart).
async function holdLock(redis, prefix) {
  const state = target(prefix);
  const key = `${outboxKey(prefix)}:lock`;
  const ttl = integer("MIRROR_LOCK_TTL_MS", 30000, { min: 5000 });
  state.lockToken ||= crypto.randomUUID();
  if ((await redis.get(key)) === state.lockToken) {
    await redis.pExpire(key, ttl);
    return true;
  }
  return (await redis.set(key, state.lockToken, { NX: true, PX: ttl })) === "OK";
}

async function drainOutbox(prefix = PRIMARY) {
  const redis = await require("./redis").getRedisClient();
  if (!redis?.isOpen) throw new Error("Redis unavailable");
  if (!(await holdLock(redis, prefix))) return { applied: 0, more: false };
  const state = target(prefix);
  const { stats } = state;
  const key = outboxKey(prefix);
  const batch = integer("MIRROR_APPLY_BATCH", 200, { min: 1 });
  let applied = 0;
  while (applied < batch && state.running) {
    const raws = await redis.lRange(key, 0, batch - applied - 1);
    if (!raws.length) return { applied, more: false };
    const entries = raws.map((raw) => {
      try {
        return JSON.parse(raw);
      } catch {
        return null;
      }
    });
    if (entries.every(Boolean)) {
      try {
        await applyEntries(prefix, entries);
        stats.applied += entries.length;
        stats.lastAppliedAt = new Date().toISOString();
        await redis.lTrim(key, entries.length, -1);
        applied += entries.length;
        continue;
      } catch (error) {
        if (!deadLetterable(error)) throw error;
      }
    }
    // An entry was rejected or unreadable: replay the batch one entry at a time so only that
    // entry is dead-lettered.
    applied += await drainOneByOne(redis, prefix, raws.length);
  }
  return { applied, more: true };
}

async function drainOneByOne(redis, prefix, count) {
  const state = target(prefix);
  const { stats } = state;
  const key = outboxKey(prefix);
  let applied = 0;
  while (applied < count && state.running) {
    const raw = await redis.lIndex(key, 0);
    if (raw == null) return applied;
    let entry;
    try {
      entry = JSON.parse(raw);
      await applyEntries(prefix, [entry]);
      stats.applied += 1;
      stats.lastAppliedAt = new Date().toISOString();
    } catch (error) {
      if (entry && !deadLetterable(error)) throw error;
      stats.deadLettered += 1;
      logger.error("[Mirror] statement rejected by the mirror; moved to dead letters", {
        database: databaseName(prefix),
        error: error.message,
        code: error.code,
      });
      await redis
        .multi()
        .rPush(
          `${key}:dead`,
          JSON.stringify({ ...(entry || { raw }), error: error.message, code: error.code }),
        )
        .lTrim(`${key}:dead`, -DEAD_LETTER_LIMIT, -1)
        .exec();
    }
    await redis.lPop(key);
    applied += 1;
  }
  return applied;
}

function startMirrorWorker() {
  const prefixes = mirrorTargets();
  const keys = prefixes.map((prefix) => outboxKey(prefix));
  // Two databases sharing an outbox would each pop the other's entries.
  if (new Set(keys).size !== keys.length) throw new Error(`Mirror databases share an outbox key: ${keys.join(", ")}`);
  for (const prefix of prefixes) startWorker(prefix);
}

function startWorker(prefix) {
  const state = target(prefix);
  if (state.running) return;
  state.running = true;
  const { stats } = state;
  const idleMs = integer("MIRROR_POLL_MS", 500, { min: 50 });
  const maxBackoffMs = integer("MIRROR_RETRY_MAX_MS", 30000, { min: 1000 });
  let backoffMs = 0;
  const loop = async () => {
    if (!state.running) return;
    let delay = idleMs;
    try {
      const { more } = await drainOutbox(prefix);
      backoffMs = 0;
      if (more) delay = 0;
    } catch (error) {
      backoffMs = Math.min(maxBackoffMs, backoffMs ? backoffMs * 2 : 1000);
      delay = backoffMs;
      if (stats.lastError !== error.message) {
        logger.error("[Mirror] apply failed; retrying", {
          database: databaseName(prefix),
          error: error.message,
          code: error.code,
          retryInMs: delay,
        });
      }
      stats.lastError = error.message;
      stats.lastErrorAt = new Date().toISOString();
    }
    if (state.running) state.timer = setTimeout(() => void loop(), delay);
  };
  logger.info("[Mirror] worker started", { database: databaseName(prefix), outbox: outboxKey(prefix) });
  void loop();
}

async function getMirrorStatus(prefix = PRIMARY) {
  if (!mirrorTargets().includes(prefix)) return { enabled: false };
  const status = { enabled: true, prefix, database: databaseName(prefix), ...target(prefix).stats };
  const redis = await require("./redis").getRedisClient();
  if (redis?.isOpen) {
    const key = outboxKey(prefix);
    const [backlog, deadLetters, oldest] = await Promise.all([
      redis.lLen(key),
      redis.lLen(`${key}:dead`),
      redis.lIndex(key, 0),
    ]);
    status.backlog = backlog;
    status.deadLetters = deadLetters;
    try {
      status.oldestQueuedAt = oldest ? JSON.parse(oldest).at : null;
    } catch {
      status.oldestQueuedAt = null;
    }
  }
  return status;
}

// Resolves once every committed write so far has reached the outbox.
function flushRecording() {
  return Promise.all([...targets.values()].map((state) => state.recording));
}

async function closeMirror() {
  for (const state of targets.values()) {
    state.running = false;
    state.swept = false;
    clearTimeout(state.timer);
  }
  await flushRecording();
  for (const [prefix, state] of targets) {
    if (state.lockToken) {
      try {
        const redis = await require("./redis").getRedisClient();
        const key = `${outboxKey(prefix)}:lock`;
        if (redis?.isOpen && (await redis.get(key)) === state.lockToken) await redis.del(key);
      } catch {
        // The lock expires on its own.
      }
    }
    if (!state.pool) continue;
    const current = state.pool;
    state.pool = undefined;
    await current.end();
  }
}

module.exports = {
  mirrorEnabled,
  mirrorTargets,
  databaseName,
  getMirrorPool,
  wrapPool,
  queryWithMirror,
  queueForMirror,
  querySourceOnly,
  startMirrorWorker,
  drainOutbox,
  getMirrorStatus,
  flushRecording,
  closeMirror,
  outboxKey,
  isWrite,
};
