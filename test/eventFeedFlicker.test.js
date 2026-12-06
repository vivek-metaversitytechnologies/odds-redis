const test = require("node:test");
const assert = require("node:assert/strict");

process.env.EVENT_AUDIT_ENABLED = "false";
process.env.SPORT_IDS = "4";
process.env.MIRROR_DB_ENABLED = "false";

const db = require("../src/config/sourceDb");
const provider = require("../src/services/providerApi");
const redis = require("../src/config/redis");
const subscriptions = require("../src/services/marketSubscriptionService");
const frontendSocket = require("../src/services/frontendSocketService");
const lifecycle = require("../src/services/eventLifecyclePolicy");

// eventSync keeps the getSourcePool it was loaded with; each test sets the pool behind it.
let pool;
db.getSourcePool = () => pool;
const { syncEvents } = require("../src/cron/eventSync");

const EVENT_ID = 36298670;

// One live cricket match whose vendor gameOver flag is set per poll; `openPrimary` says whether
// its Match Odds is still unsettled (status=1) in the database.
function harness(t, { openPrimary }) {
  lifecycle.resetForTests();
  const state = { gameOver: false, openPrimary, removed: [] };
  t.mock.method(provider, "events", async () => ({
    data: [
      {
        id: EVENT_ID,
        name: "Sudurpaschim Royals v Janakpur Bolts",
        sportId: 4,
        leagueId: 12345,
        startTime: "2026-11-10T11:15:00Z",
        inPlay: !state.gameOver,
        gameOver: state.gameOver,
      },
    ],
  }));
  const connection = {
    query: async () => [[]],
    beginTransaction: async () => {},
    commit: async () => {},
    rollback: async () => {},
    release: () => {},
  };
  pool = {
    getConnection: async () => connection,
    query: async (sql) =>
      sql.includes("SELECT DISTINCT eventid FROM t_market") && state.openPrimary ? [[{ eventid: EVENT_ID }]] : [[]],
  };
  t.mock.method(redis, "writeDiscoveryEvents", async () => 1);
  t.mock.method(redis, "writeEvents", async () => 1);
  t.mock.method(redis, "removeEvent", async (eventId) => state.removed.push(eventId));
  t.mock.method(subscriptions, "restoreMarketEligibility", () => {});
  t.mock.method(subscriptions, "unsubscribeEventMarkets", async () => {});
  t.mock.method(frontendSocket, "publishEventRemoved", () => true);
  const poll = async (gameOver) => {
    state.gameOver = gameOver;
    return syncEvents();
  };
  return { state, poll };
}

test("a gameOver flicker never closes a match whose Match Odds is still open", async (t) => {
  const { state, poll } = harness(t, { openPrimary: true });
  // The Janakpur pattern: three short flickers of 2-3 polls while the match is live.
  for (const streak of [2, 2, 3]) {
    for (let i = 0; i < streak; i += 1) await poll(true);
    await poll(false);
  }
  assert.deepEqual(state.removed, []);
  assert.equal(lifecycle.isConfirmed(EVENT_ID), false);
});

test("the event feed still closes a match with an open primary after 10 consecutive polls", async (t) => {
  const { state, poll } = harness(t, { openPrimary: true });
  for (let i = 0; i < 9; i += 1) await poll(true);
  assert.deepEqual(state.removed, []);
  await poll(true);
  assert.deepEqual(state.removed, [EVENT_ID]);
});

test("without an open primary, 2 polls still close it, and the vendor relisting it as live reopens it", async (t) => {
  const { state, poll } = harness(t, { openPrimary: false });
  await poll(true);
  assert.deepEqual(state.removed, []);
  const closed = await poll(true);
  assert.equal(closed.retired.events, 1);
  assert.deepEqual(state.removed, [EVENT_ID]);
  const reopened = await poll(false);
  assert.equal(reopened.retired.events, 0);
  assert.equal(lifecycle.isConfirmed(EVENT_ID), false);
  assert.deepEqual(state.removed, [EVENT_ID]);
});

test("a feed withdrawal keeps a confirmation another source still holds", () => {
  lifecycle.resetForTests();
  for (const source of ["event-feed", "socket-primary-game-over"]) {
    lifecycle.observe({ eventId: 7, source, terminal: true });
    lifecycle.observe({ eventId: 7, source, terminal: true });
  }
  assert.equal(lifecycle.clearConfirmed(7, "event-feed-active", "event-feed"), false);
  assert.equal(lifecycle.isConfirmed(7), true);
  assert.equal(lifecycle.clearConfirmed(7), true);
  assert.equal(lifecycle.isConfirmed(7), false);
});
