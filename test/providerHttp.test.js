const test = require("node:test");
const assert = require("node:assert/strict");
const http = require("node:http");
const provider = require("../src/services/providerApi");

test("provider requests send JSON, survive a mid-response close, and retry", async (t) => {
  let calls = 0;
  const server = http.createServer((req, res) => {
    calls += 1;
    if (req.url.startsWith("/cut")) {
      // Promise 100 bytes, send 5, then drop the socket: the case that crashed global fetch.
      res.writeHead(200, { "Content-Type": "application/json", "Content-Length": "100" });
      res.write("{\"a\":");
      return setTimeout(() => res.socket.destroy(), 20);
    }
    let raw = "";
    req.on("data", (chunk) => (raw += chunk));
    req.on("end", () => {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ method: req.method, auth: req.headers.authorization, body: raw ? JSON.parse(raw) : null }));
    });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => server.close());
  process.env.PROVIDER_BASE_URL = `http://127.0.0.1:${server.address().port}/`;
  process.env.PROVIDER_TOKEN = "t0k";

  const echoed = await provider.request("/echo", { method: "POST", body: { mids: ["1.2"] }, retries: 0 });
  assert.deepEqual(echoed, { method: "POST", auth: "Bearer t0k", body: { mids: ["1.2"] } });

  calls = 0;
  await assert.rejects(provider.request("/cut", { retries: 1 }));
  assert.equal(calls, 2, "a cut response is retried like any network error");
});
