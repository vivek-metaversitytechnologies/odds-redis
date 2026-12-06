const test = require("node:test");
const assert = require("node:assert/strict");
const { frontendEventPayload } = require("../src/config/redis");

const fancy = (mid, srno) => ({ mid, sid: mid, nation: mid, srno, gstatus: "ACTIVE" });
const ids = (entries) => entries.map((entry) => entry.mid);

test("market sections are ordered by the vendor's srno, numerically, unnumbered last, ties stable", () => {
  const stored = {
    Fancy2: [fancy("4.a-F2", "16"), fancy("4.b-F2", ""), fancy("4.c-F2", "6"), fancy("4.d-F2", "10"), fancy("4.e-F2", "10")],
    Fancy3: [fancy("4.a-F3", "10"), fancy("4.b-F3", "9"), fancy("4.c-F3", "9")],
    Khado: [fancy("4.a-KD", "64"), fancy("4.b-KD", "13")],
  };
  const before = JSON.stringify(stored);

  const output = frontendEventPayload(stored);

  assert.deepEqual(ids(output.Fancy2), ["4.c-F2", "4.d-F2", "4.e-F2", "4.a-F2", "4.b-F2"]);
  assert.deepEqual(ids(output.Fancy3), ["4.b-F3", "4.c-F3", "4.a-F3"]);
  // Khado's srno is its `d` difference badge, not a display order.
  assert.deepEqual(ids(output.Khado), ["4.a-KD", "4.b-KD"]);
  assert.equal(JSON.stringify(stored), before, "the stored payload is not reordered in place");
});
