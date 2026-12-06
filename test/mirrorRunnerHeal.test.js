const test = require("node:test");
const assert = require("node:assert/strict");
const db = require("../src/config/sourceDb");
const mirrorDb = require("../src/config/mirrorDb");
const provider = require("../src/services/providerApi");

// Source runner rows by market id; discovery takes getSourcePool at load time, so the fake is
// installed before it is required.
const sourceRunners = new Map();
const sourceQueries = [];
db.getSourcePool = () => ({
  query: async (sql, ids) => {
    sourceQueries.push(sql);
    const rows = ids.flatMap((id) => sourceRunners.get(id) || []);
    if (sql.includes("SELECT DISTINCT marketid")) return [[...new Set(rows.map((row) => row.marketid))].map((marketid) => ({ marketid }))];
    return [rows];
  },
});
const { fetchAndStoreRunners } = require("../src/cron/marketDiscoverySync");

// `mirrorMarkets` (markets whose runners the mirror holds) is one Set (top6060 alone) or
// { prefix: Set } for several client databases. Every queried market exists in the mirror unless
// listed in `notInMirror`.
function mockMirror(t, mirrorMarkets, notInMirror = new Set()) {
  const byPrefix = mirrorMarkets instanceof Set ? { MIRROR_DB: mirrorMarkets } : mirrorMarkets;
  const mirrorQueries = [];
  const queued = [];
  t.mock.method(mirrorDb, "mirrorEnabled", () => true);
  t.mock.method(mirrorDb, "mirrorTargets", () => Object.keys(byPrefix));
  t.mock.method(mirrorDb, "getMirrorPool", (prefix) => ({
    query: async (sql, ids) => {
      mirrorQueries.push(ids);
      return [
        ids
          .filter((id) => !notInMirror.has(id))
          .map((marketid) => ({ marketid, has_runners: byPrefix[prefix].has(marketid) ? 1 : 0 })),
      ];
    },
  }));
  t.mock.method(mirrorDb, "queueForMirror", (sql, values, prefix) => queued.push({ sql, values, prefix }));
  t.mock.method(provider, "runners", async () => assert.fail("source already holds the runners"));
  return { mirrorQueries, queued };
}

test("source runners missing from the mirror are queued once per cooldown", async (t) => {
  sourceRunners.set("1.501", [
    { createdon: "2026-10-13 16:21:11.135000", marketid: "1.501", runner_name: "Over", selectionid: 1, is_redis_updated: 0 },
    { createdon: "2026-10-13 16:21:11.135000", marketid: "1.501", runner_name: "Under", selectionid: 2, is_redis_updated: 0 },
  ]);
  sourceRunners.set("1.502", [
    { createdon: "2026-10-13 16:21:11.135000", marketid: "1.502", runner_name: "Home", selectionid: 3, is_redis_updated: 1 },
  ]);
  const { mirrorQueries, queued } = mockMirror(t, new Set(["1.502"]));

  const result = await fetchAndStoreRunners(["1.501", "1.502"]);
  assert.equal(result.mirrorRepairedMarkets, 1);
  assert.equal(queued.length, 1);
  assert.match(queued[0].sql, /INSERT INTO t_selectionid/);
  assert.equal(queued[0].prefix, "MIRROR_DB");
  assert.deepEqual(queued[0].values, [[
    ["2026-10-13 16:21:11.135000", "1.501", "Over", 1, 0],
    ["2026-10-13 16:21:11.135000", "1.501", "Under", 2, 0],
  ]]);

  // 1.502 is confirmed in the mirror and 1.501 is cooling down: neither is checked again.
  const again = await fetchAndStoreRunners(["1.501", "1.502"]);
  assert.equal(again.mirrorRepairedMarkets, 0);
  assert.equal(queued.length, 1);
  assert.equal(mirrorQueries.length, 1);
});

test("a mirror failure leaves runner discovery intact", async (t) => {
  sourceRunners.set("1.503", [
    { createdon: "2026-10-14 10:00:00.000000", marketid: "1.503", runner_name: "Away", selectionid: 4, is_redis_updated: 0 },
  ]);
  mockMirror(t, new Set());
  t.mock.method(mirrorDb, "getMirrorPool", () => ({
    query: async () => { throw new Error("connect ETIMEDOUT"); },
  }));

  const result = await fetchAndStoreRunners(["1.503"]);
  assert.equal(result.mirrorRepairedMarkets, 0);
  assert.equal(result.requestedMarkets, 0);
});

test("nothing is checked while the mirror is disabled", async (t) => {
  sourceRunners.set("1.504", [
    { createdon: "2026-10-14 10:00:00.000000", marketid: "1.504", runner_name: "Draw", selectionid: 5, is_redis_updated: 0 },
  ]);
  const { mirrorQueries, queued } = mockMirror(t, new Set());
  t.mock.method(mirrorDb, "mirrorEnabled", () => false);
  t.mock.method(mirrorDb, "mirrorTargets", () => []);
  sourceQueries.length = 0;

  const result = await fetchAndStoreRunners(["1.504"]);
  assert.equal(result.mirrorRepairedMarkets, 0);
  assert.equal(mirrorQueries.length, 0);
  assert.equal(queued.length, 0);
  assert.equal(sourceQueries.length, 1);
});

test("each client database is checked and repaired on its own", async (t) => {
  sourceRunners.set("1.505", [
    { createdon: "2026-10-14 10:00:00.000000", marketid: "1.505", runner_name: "Yes", selectionid: 6, is_redis_updated: 0 },
  ]);
  // top6060 already holds 1.505; testant does not.
  const { queued } = mockMirror(t, { MIRROR_DB: new Set(["1.505"]), testant: new Set() });

  const result = await fetchAndStoreRunners(["1.505"]);
  assert.equal(result.mirrorRepairedMarkets, 1);
  assert.deepEqual(
    queued.map((entry) => entry.prefix),
    ["testant"],
  );

  // A failing client database does not stop the next one from being checked.
  sourceRunners.set("1.506", [
    { createdon: "2026-10-14 10:00:00.000000", marketid: "1.506", runner_name: "No", selectionid: 7, is_redis_updated: 0 },
  ]);
  t.mock.method(mirrorDb, "getMirrorPool", (prefix) => ({
    query: async () => {
      if (prefix === "MIRROR_DB") throw new Error("connect ETIMEDOUT");
      return [[{ marketid: "1.506", has_runners: 0 }]];
    },
  }));
  const again = await fetchAndStoreRunners(["1.506"]);
  assert.equal(again.mirrorRepairedMarkets, 1);
  assert.equal(queued.at(-1).prefix, "testant");
});

test("a market the client database does not hold (excluded or not yet received) gets no runners", async (t) => {
  sourceRunners.set("1.507", [
    { createdon: "2026-10-14 10:00:00.000000", marketid: "1.507", runner_name: "Home", selectionid: 8, is_redis_updated: 0 },
  ]);
  const { mirrorQueries, queued } = mockMirror(t, { testant: new Set() }, new Set(["1.507"]));

  const result = await fetchAndStoreRunners(["1.507"]);
  assert.equal(result.mirrorRepairedMarkets, 0);
  assert.equal(queued.length, 0);
  // Cooling down, not confirmed: it is checked again once the cooldown ends.
  await fetchAndStoreRunners(["1.507"]);
  assert.equal(mirrorQueries.length, 1);
});
