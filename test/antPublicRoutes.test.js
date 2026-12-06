const assert = require("node:assert/strict");
const test = require("node:test");
const request = require("supertest");
const redis = require("../src/config/redis");
const redisController = require("../src/controllers/redisController");
const { createPublicApiApp } = require("../src/publicApiApp");

const cricketEvent = {
  Odds: [
    { Name: "Match Odds", marketId: "1.1", sportId: 4 },
    { Name: "Tied Match", marketId: "1.2", sportId: 4 },
  ],
  Bookmaker: [
    { t: "Bookmaker", mid: "4.9-BM", sid: 1, sportId: 4 },
    { t: "Bookmaker2", mid: "1.1-BM2", sid: 2, sportId: 4 },
  ],
  Fancy2: [{ sid: "4.7-F2", nation: "6 over runs" }],
  Khado: [],
};

test("ant event feed drops Match Odds and Bookmaker2 and keeps the rest", async (t) => {
  t.mock.method(redis, "getEventSnapshot", async () => structuredClone(cricketEvent));
  for (const path of ["/ant/betfair_api/fancy/sap/36397946", "/ant/betfair_api/fancy/36397946"]) {
    const { body } = await request(createPublicApiApp()).get(path).expect(200);
    assert.deepEqual(
      body.Odds.map((market) => market.Name),
      ["Tied Match"],
    );
    assert.deepEqual(
      body.Bookmaker.map((row) => row.mid),
      ["4.9-BM"],
    );
    assert.equal(body.Fancy2.length, 1);
    assert.deepEqual(body.Khado, []);
  }
  await request(createPublicApiApp()).get("/ant/betfair_api/fancy/sap/x").expect(400);
});

test("ant event feed returns an empty payload for football and tennis events", async (t) => {
  t.mock.method(redis, "getEventSnapshot", async () => ({
    Odds: [{ Name: "Over/Under 2.5 Goals", marketId: "1.5", sportId: 1 }],
    Bookmaker: [],
    Fancy2: [],
  }));
  const { body } = await request(createPublicApiApp()).get("/ant/betfair_api/fancy/sap/5").expect(200);
  assert.deepEqual(body, { Odds: [], Bookmaker: [], Fancy2: [] });
});

test("ant match lists are cricket only, without Match Odds prices", async (t) => {
  const matches = [
    {
      matchId: 1,
      matchName: "A v B",
      inPlay: true,
      marketId: "1.1",
      team1Back: 1.5,
      team1Lay: 1.6,
      bm: true,
    },
    {
      matchId: 2,
      matchName: "C v D",
      inPlay: false,
      marketId: "1.2",
      team1Back: 2,
      team1Lay: 2.1,
      bm: false,
    },
  ];
  const loads = [];
  t.mock.method(redisController, "loadActiveMatches", async (sportId) => {
    loads.push(sportId);
    return structuredClone(matches);
  });
  const app = createPublicApiApp();

  const cricket = await request(app).get("/ant/betfair_api/active_match/v5/4").expect(200);
  assert.equal(cricket.body.status, true);
  assert.deepEqual(cricket.body.data[0], {
    matchId: 1,
    matchName: "A v B",
    inPlay: true,
    bm: true,
    team1Back: 0,
    team1Lay: 0,
    team2Back: 0,
    team2Lay: 0,
    drawBack: 0,
    drawLay: 0,
  });
  assert.equal(cricket.body.data.length, 2);

  for (const sport of ["1", "2", "v5/1"]) {
    const other = await request(app).get(`/ant/betfair_api/active_match/${sport}`).expect(200);
    assert.deepEqual(other.body.data, []);
  }
  assert.deepEqual(loads, [4], "other sports never read Redis");

  const inPlay = await request(app).get("/ant/betfair_api/active_match").expect(200);
  assert.deepEqual(
    inPlay.body.data.map((group) => [
      group.sportid,
      group.name,
      group.matchList.map((match) => match.matchId),
    ]),
    [[4, "Cricket", [1]]],
  );
});

test("ant my-ip returns the address nginx saw, not one the client claims", async () => {
  const app = createPublicApiApp();
  const proxied = await request(app)
    .get("/ant/betfair_api/my-ip")
    .set("X-Real-IP", "203.0.113.7")
    .set("X-Forwarded-For", "198.51.100.1, 203.0.113.7")
    .expect(200);
  assert.deepEqual(proxied.body, { ip: "203.0.113.7" });
  const direct = await request(app).get("/ant/betfair_api/my-ip").expect(200);
  assert.match(direct.body.ip, /^(127\.0\.0\.1|::1)$/);
});
