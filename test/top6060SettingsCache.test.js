const test = require("node:test");
const assert = require("node:assert/strict");
const cache = require("../src/services/top6060SettingsCache");
const { isMirrorMatchOdds } = require("../src/utils/marketLimits");

function fakeRedis(entries) {
  const store = new Map(Object.entries(entries));
  const writes = [];
  return {
    isOpen: true,
    store,
    writes,
    get: async (key) => store.get(key) ?? null,
    set: async (key, value, options) => {
      writes.push([key, options]);
      store.set(key, value);
    },
  };
}

test("cached Match Odds max bet is raised to the floor, keeping other fields and the TTL", async (t) => {
  const redis = fakeRedis({
    "matchsettings:7:1.1": JSON.stringify({
      eventId: 7,
      marketId: "1.1",
      type: "market",
      minBet: 100,
      maxBet: 1,
    }),
    "matchsettings:7:1.2": JSON.stringify({ eventId: 7, marketId: "1.2", type: "market", maxBet: 10000 }),
    "matchsettings:7:4.1-F2": JSON.stringify({ eventId: 7, fancyId: "4.1-F2", type: "fancy", maxBet: 1 }),
  });
  cache.__testing__.setClient(redis);
  t.after(() => cache.__testing__.setClient(undefined));

  assert.equal(await cache.floorMatchOdds("7", "1.1", 500), 10000);
  assert.deepEqual(JSON.parse(redis.store.get("matchsettings:7:1.1")), {
    eventId: 7,
    marketId: "1.1",
    type: "market",
    minBet: 100,
    maxBet: 10000,
  });
  assert.deepEqual(redis.writes, [["matchsettings:7:1.1", { KEEPTTL: true }]]);

  assert.equal(await cache.floorMatchOdds("7", "1.1", 50000), 50000, "higher values pass through");
  assert.equal(await cache.floorMatchOdds("7", "1.2", 1), null, "already at the floor: no write");
  assert.equal(await cache.floorMatchOdds("7", "4.1-F2", 1), null, "fancies are never touched");
  assert.equal(await cache.floorMatchOdds("7", "1.9", 1), null, "missing keys are not created");
  assert.equal(redis.writes.length, 2);
});

test("only a named Match Odds that is not a Bookmaker2 clone gets the floor", () => {
  assert.equal(isMirrorMatchOdds(" Match Odds ", "1.1"), true);
  assert.equal(isMirrorMatchOdds("Match Odds", "1.1-BM2"), false);
  assert.equal(isMirrorMatchOdds("Bookmaker", "1.1"), false);
  assert.equal(isMirrorMatchOdds(null, "1.1"), false);
});

test("every client backend's cache is floored; one failing does not stop the others", async (t) => {
  const mirrorDb = require("../src/config/mirrorDb");
  t.mock.method(mirrorDb, "mirrorTargets", () => ["MIRROR_DB", "testant"]);
  const entry = JSON.stringify({ eventId: 7, marketId: "1.1", type: "market", maxBet: 1 });
  const testant = fakeRedis({ "matchsettings:7:1.1": entry });
  cache.__testing__.setClient(
    {
      ...fakeRedis({}),
      get: async () => {
        throw new Error("READONLY");
      },
    },
    "MIRROR_DB",
  );
  cache.__testing__.setClient(testant, "testant");
  t.after(() => {
    cache.__testing__.setClient(undefined, "MIRROR_DB");
    cache.__testing__.setClient(undefined, "testant");
  });

  await cache.floorMatchOddsEverywhere("7", "1.1", 500);
  assert.equal(JSON.parse(testant.store.get("matchsettings:7:1.1")).maxBet, 10000);
});

test("an extra database's backend Redis is read from MIRROR_SETTINGS_REDIS_URLS", (t) => {
  process.env.MIRROR_SETTINGS_REDIS_URLS = "other=redis://a:1, testant=redis://default:p=w@b:2";
  t.after(() => delete process.env.MIRROR_SETTINGS_REDIS_URLS);
  const { settingsRedisUrl } = cache.__testing__;
  assert.equal(settingsRedisUrl("testant"), "redis://default:p=w@b:2", "split on the first = only");
  assert.equal(settingsRedisUrl("missing"), null);
  assert.match(settingsRedisUrl("MIRROR_DB"), /mutual-brown-frame/);
});

test("closing quits every open client so shutdown is not held open, even if one quit fails", async () => {
  const quit = [];
  const client = (name, fails = false) => ({
    isOpen: true,
    quit: async () => {
      quit.push(name);
      if (fails) throw new Error("socket closed");
    },
  });
  cache.__testing__.setClient(client("top6060", true));
  cache.__testing__.setClient(client("testant"), "testant");
  await cache.closeTop6060Cache();
  assert.deepEqual(quit.sort(), ["testant", "top6060"]);
  await cache.closeTop6060Cache();
  assert.equal(quit.length, 2, "closed clients are forgotten");
});
