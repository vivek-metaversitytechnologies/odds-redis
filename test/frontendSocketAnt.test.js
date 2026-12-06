const assert = require("node:assert/strict");
const http = require("node:http");
const test = require("node:test");
const { io: connect } = require("socket.io-client");
const redis = require("../src/config/redis");
const providerSocket = require("../src/services/websocketService");
const frontendSocket = require("../src/services/frontendSocketService");

const event = {
  Odds: [
    { Name: "Match Odds", marketId: "1.1", sportId: 4 },
    { Name: "Tied Match", marketId: "1.2", sportId: 4 },
  ],
  Bookmaker: [
    { t: "Bookmaker", mid: "4.9-BM", sportId: 4 },
    { t: "Bookmaker2", mid: "1.1-BM2", sportId: 4 },
  ],
  Fancy2: [{ sid: "4.7-F2", nation: "6 over runs" }],
};

test("the /ant namespace gets the event filtered as the /ant REST feed is; the default one gets it whole", async (t) => {
  const publishers = {};
  t.mock.method(providerSocket, "setTickPublisher", (fn) => (publishers.tick = fn));
  t.mock.method(providerSocket, "setScorePublisher", (fn) => (publishers.score = fn));
  t.mock.method(providerSocket, "setRawTickPublisher", () => {});
  t.mock.method(redis, "getEventSnapshot", async () => structuredClone(event));
  t.mock.method(redis, "getScore", async () => null);
  t.mock.method(redis, "frontendEventPayload", (payload) => payload);

  const server = http.createServer();
  frontendSocket.attachFrontendSocket(server);
  await new Promise((resolve) => server.listen(0, resolve));
  const url = `http://127.0.0.1:${server.address().port}`;
  const ant = connect(`${url}/ant`, { transports: ["websocket"] });
  const plain = connect(url, { transports: ["websocket"] });
  t.after(async () => {
    ant.close();
    plain.close();
    await frontendSocket.closeFrontendSocket();
    await new Promise((resolve) => server.close(resolve));
  });

  const subscribe = (socket) => socket.emitWithAck("subscribe:event", "36397946");
  const antAck = await subscribe(ant);
  const plainAck = await subscribe(plain);
  const names = (payload) => payload.Odds.map((market) => market.Name);
  assert.deepEqual(names(antAck.snapshot), ["Tied Match"]);
  assert.deepEqual(
    antAck.snapshot.Bookmaker.map((row) => row.mid),
    ["4.9-BM"],
  );
  assert.deepEqual(names(plainAck.snapshot), ["Match Odds", "Tied Match"]);

  const nextTick = (socket) => new Promise((resolve) => socket.once("tick", resolve));
  const ticks = Promise.all([nextTick(ant), nextTick(plain)]);
  publishers.tick("36397946", structuredClone(event), Date.now());
  const [antTick, plainTick] = await ticks;
  assert.deepEqual(names(antTick.data), ["Tied Match"]);
  assert.equal(antTick.data.Fancy2.length, 1);
  assert.equal(plainTick.data.Odds.length, 2);

  const football = { Odds: [{ Name: "Over/Under 2.5 Goals", marketId: "1.5", sportId: 1 }], Fancy2: [] };
  const footballTick = nextTick(ant);
  publishers.tick("36397946", football, Date.now());
  assert.deepEqual((await footballTick).data, { Odds: [], Fancy2: [] });
});
