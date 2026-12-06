const test = require("node:test");
const assert = require("node:assert/strict");
const http = require("node:http");
const net = require("node:net");
const { trackConnections } = require("../src/utils/closeHttpServer");

test("closing the HTTP server destroys a connection still open after the grace period", async () => {
  // A request that never gets a response holds server.close() open on its own.
  const server = http.createServer(() => {});
  const close = trackConnections(server);
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const client = net.connect(server.address().port, "127.0.0.1");
  await new Promise((resolve) => client.once("connect", resolve));
  client.write("GET /slow HTTP/1.1\r\nHost: x\r\n\r\n");
  await new Promise((resolve) => setTimeout(resolve, 50));
  const clientClosed = new Promise((resolve) => client.once("close", resolve));

  const startedAt = Date.now();
  await close(200);

  assert.ok(Date.now() - startedAt < 2000, "close waited on the stuck request");
  await clientClosed;
});

test("an idle server closes without waiting for the grace period", async () => {
  const server = http.createServer((req, res) => res.end("ok"));
  const close = trackConnections(server);
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const startedAt = Date.now();
  await close(5000);
  assert.ok(Date.now() - startedAt < 1000);
});

test("a frontend WebSocket that never answers the close frame does not hold socket.io shutdown for 30s", async () => {
  const { Server } = require("socket.io");
  const server = http.createServer();
  const close = trackConnections(server);
  const io = new Server(server);
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const client = net.connect(server.address().port, "127.0.0.1");
  client.write(
    "GET /socket.io/?EIO=4&transport=websocket HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
      "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
  );
  await new Promise((resolve) => client.once("data", resolve));
  client.pause(); // a silent client: the server's close frame is never answered

  // Same order as shutdown in server.js.
  const startedAt = Date.now();
  const serverClosed = close(200);
  await new Promise((resolve) => io.close(resolve));
  await serverClosed;

  assert.ok(Date.now() - startedAt < 3000, `shutdown took ${Date.now() - startedAt}ms`);
  client.destroy();
});
