const test = require("node:test");
const assert = require("node:assert/strict");
const sourceDb = require("../src/config/sourceDb");
const { providerLimits } = require("../src/utils/marketLimits");

test("only the provider's max stake is taken; its min stake is always ignored", () => {
  assert.deepEqual(providerLimits({ ms: "50", mas: 200000 }), { providerMaxBet: 200000 });
  assert.deepEqual(providerLimits({ mas: "0" }), { providerMaxBet: 0 });
  assert.deepEqual(providerLimits({ ms: 50 }), {});
  for (const value of [null, undefined, "", " ", false, [], {}, -1, "invalid", Infinity]) {
    assert.deepEqual(providerLimits({ ms: 50, mas: value }), {});
  }
});

test("market settings persist both DB tables and preserve live prices across later ticks", async (t) => {
  const rows = new Map([
    [
      "1.9904",
      {
        marketid: "1.9904",
        eventid: 9904,
        marketname: "Runs Line",
        mtype: "line-market",
        isactive: true,
        minbet: 100,
        maxbet: 1000,
      },
    ],
    [
      "4.9904-F2",
      {
        marketid: "4.9904-F2",
        fancyid: "4.9904-F2",
        eventid: 9904,
        marketname: "Session Runs",
        mtype: "session",
        isactive: true,
        minbet: 100,
        maxbet: 1000,
      },
    ],
  ]);
  let staged = [];
  let failFancy = false;
  let commits = 0;
  let rollbacks = 0;
  const connection = {
    beginTransaction: async () => {
      staged = [];
    },
    query: async (sql, params) => {
      if (sql.includes("SELECT marketid,marketname,maxbet FROM t_market")) {
        const [marketId, eventId] = params;
        const row = rows.get(marketId);
        const name = row?.fancyid ? null : row?.marketname;
        return [row && String(row.eventid) === String(eventId) ? [{ marketid: marketId, marketname: name, maxbet: row.maxbet }] : []];
      }
      assert.match(sql, /target.eventid=limits_update.eventid/);
      if (failFancy && sql.includes("t_matchfancy")) throw new Error("DB failure");
      assert.doesNotMatch(sql, /minbet/);
      const [id, eventId, max] = params;
      const row = rows.get(id);
      if (row && String(row.eventid) === eventId && Boolean(row.fancyid) === sql.includes("t_matchfancy")) {
        const floored = sql.includes("GREATEST") && row.marketname === "Match Odds" ? Math.max(max, 10000) : max;
        staged.push(() => {
          row.maxbet = floored;
        });
      }
      return [{ affectedRows: row ? 1 : 0 }];
    },
    commit: async () => {
      staged.forEach((apply) => apply());
      commits += 1;
    },
    rollback: async () => {
      staged = [];
      rollbacks += 1;
    },
    release: () => {},
  };
  t.mock.method(sourceDb, "getSourcePool", () => ({
    getConnection: async () => connection,
    query: async (sql, ids) => [
      [...rows.values()].filter(
        (row) => ids.includes(row.marketid) && Boolean(row.fancyid) === sql.includes("t_matchfancy"),
      ),
    ],
  }));
  const redis = require("../src/config/redis");
  const store = new Map();
  const client = {
    isOpen: true,
    get: async (key) => store.get(key) || null,
    set: async (key, value) => {
      store.set(key, value);
    },
    multi() {
      const ops = [];
      const transaction = {
        set(key, value) {
          ops.push([key, value]);
          return transaction;
        },
        async exec() {
          for (const [key, value] of ops) store.set(key, value);
        },
      };
      return transaction;
    },
  };
  redis.__testing__.reset();
  redis.__testing__.setRedisClient(client);
  t.after(() => redis.__testing__.reset());
  const tick = { eid: 9904, mid: "1.9904", s: "OPEN", r: [{ rid: 1, s: "ACTIVE", b1: 81 }] };
  await redis.writeTicks([tick]);
  const before = JSON.parse(store.get("Data-Rs:9904")).LineMarket[0];
  const settings = { eid: 9904, mid: "1.9904", settings: { ms: "50", mas: "200000" } };
  const update = await redis.writeMarketSettings(settings);
  assert.equal(update.eventId, "9904");
  assert.deepEqual(update.payload.LineMarket[0], { ...before, maxBet: 200000 });
  assert.equal(rows.get("1.9904").minbet, 100);
  assert.equal(rows.get("1.9904").maxbet, 200000);
  assert.equal(await redis.writeMarketSettings(settings), null, "already stored: nothing to do");
  await redis.writeTicks([{ ...tick, r: [{ rid: 1, s: "ACTIVE", b1: 82 }] }]);
  const after = JSON.parse(store.get("Data-Rs:9904")).LineMarket[0];
  assert.equal(after.minBet, 100);
  assert.equal(after.maxBet, 200000);
  assert.equal(after.runners[0].ex.availableToBack[0].price, 82);
  // Queue an odds tick while the settings write is still waiting to run.
  await Promise.all([
    redis.writeMarketSettings({ ...settings, settings: { ms: 75, mas: 250000 } }),
    redis.writeTicks([tick]),
  ]);
  const concurrent = JSON.parse(store.get("Data-Rs:9904")).LineMarket[0];
  assert.equal(concurrent.minBet, 100);
  assert.equal(concurrent.maxBet, 250000);
  // A min-only update carries nothing to apply and must not touch the database.
  const beforeMinOnly = commits;
  assert.equal(await redis.writeMarketSettings({ eid: 9904, mid: "4.9904-F2", settings: { ms: 0 } }), null);
  assert.equal(commits, beforeMinOnly);
  await redis.writeMarketSettings({ eid: 9904, mid: "4.9904-F2", settings: { ms: 0, mas: 0 } });
  assert.equal(rows.get("4.9904-F2").minbet, 100);
  assert.equal(rows.get("4.9904-F2").maxbet, 0);
  const count = commits;
  await redis.writeMarketSettings({ ...settings, settings: { ms: null, mas: "bad" } });
  assert.equal(commits, count);
  failFancy = true;
  const stored = store.get("Data-Rs:9904");
  await assert.rejects(redis.writeMarketSettings({ ...settings, settings: { mas: 500 } }), /DB failure/);
  assert.equal(rollbacks, 1);
  assert.equal(rows.get("1.9904").maxbet, 250000);
  assert.equal(store.get("Data-Rs:9904"), stored);

  // An event with no Redis snapshot yet: the DB row is saved and the write is not a failure.
  failFancy = false;
  rows.set("1.9905", { marketid: "1.9905", eventid: 9905, marketname: "Winner", isactive: true, minbet: 100, maxbet: 1000 });
  assert.deepEqual(await redis.writeMarketSettings({ eid: 9905, mid: "1.9905", settings: { mas: 7000 } }), {
    eventId: "9905",
    payload: null,
    published: false,
  });
  assert.equal(rows.get("1.9905").maxbet, 7000);
  assert.equal(store.has("Data-Rs:9905"), false);

  // Match Odds keep at least 10000 in the source too; a provider value under it, once stored, is no change.
  rows.set("1.9906", { marketid: "1.9906", eventid: 9906, marketname: "Match Odds", isactive: true, minbet: 100, maxbet: 1000 });
  assert.ok(await redis.writeMarketSettings({ eid: 9906, mid: "1.9906", settings: { mas: 1 } }));
  assert.equal(rows.get("1.9906").maxbet, 10000);
  assert.equal(await redis.writeMarketSettings({ eid: 9906, mid: "1.9906", settings: { mas: 500 } }), null);
  await redis.writeMarketSettings({ eid: 9906, mid: "1.9906", settings: { mas: 50000 } });
  assert.equal(rows.get("1.9906").maxbet, 50000);
});

test("market settings reject an unknown market/event pair", async (t) => {
  const connection = {
    beginTransaction: async () => {},
    query: async () => [[]],
    commit: async () => assert.fail("unknown settings target must not commit"),
    rollback: async () => {},
    release: () => {},
  };
  t.mock.method(sourceDb, "getSourcePool", () => ({ getConnection: async () => connection }));
  const redis = require("../src/config/redis");
  await assert.rejects(
    redis.writeMarketSettings({ eid: 77, mid: "1.missing", settings: { ms: 10, mas: 100 } }),
    /target not found/,
  );
});

test("Match Odds get a max stake of at least 10000 in the source and every mirror", async (t) => {
  process.env.MIRROR_DB_ENABLED = "true";
  process.env.MIRROR_DB_HOST = "mirror.test";
  const mirror = require("../src/config/mirrorDb");
  const redis = require("../src/config/redis");
  const pushed = [];
  t.mock.method(redis, "getRedisClient", async () => ({
    isOpen: true,
    rPush: async (key, value) => pushed.push(JSON.parse(value).sql),
    memoryUsage: async () => null,
  }));
  const sourceLog = [];
  const source = { query: async (sql, params) => (sourceLog.push([sql, params]), [[]]), release: () => {} };
  const connection = await mirror.wrapPool({ getConnection: async () => source }).getConnection();
  const { persistLimits } = require("../src/utils/marketLimits");
  const rows = [
    { marketId: "1.1", eventId: "7", providerMaxBet: 500 },
    { marketId: "1.2", eventId: "7", providerMaxBet: 50000 },
  ];
  await persistLimits(connection, rows);
  await persistLimits(connection, rows, true);
  await mirror.flushRecording();
  assert.match(sourceLog[0][0], /GREATEST\(limits_update\.maxbet,10000\)/);
  assert.equal(pushed[0][0].replace(/SELECT .* AS maxbet\)/, ""), sourceLog[0][0].replace(/SELECT .* AS maxbet\)/, ""));
  assert.deepEqual(sourceLog[0][1], ["1.1", "7", 500, "1.2", "7", 50000]);
  assert.equal(pushed.length, 2);
  assert.match(
    pushed[0][0],
    /SET target\.maxbet=IF\(LOWER\(target\.marketname\)='match odds' AND target\.marketid NOT LIKE '%-BM2',GREATEST\(limits_update\.maxbet,10000\),limits_update\.maxbet\)$/,
  );
  assert.match(pushed[0][0], /SELECT '1\.1' AS marketid, '7' AS eventid, 500 AS maxbet/);
  // Fancies are mirrored exactly as written to the source.
  assert.match(pushed[1][0], /^UPDATE t_matchfancy[\s\S]*SET target\.maxbet=limits_update\.maxbet$/);
});
