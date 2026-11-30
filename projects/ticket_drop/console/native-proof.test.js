const test = require("node:test");
const assert = require("node:assert/strict");
require("./native-capture.js");
const { validCapture } = require("./native-proof.js");
const capture = globalThis.midnightNativeCapture;

test("the generated evidence matches the recorded incident boundaries", () => {
  assert.ok(validCapture(capture));
  const [before, after] = capture.boundaries;
  const sequence = x => [x.broker_next_offset, x.sqlite_net_cents, x.acknowledged_receipts, x.canonical_events, x.dbt_net_cents];
  assert.deepEqual(sequence(before), [4, 6500, 4, 3, 9500]);
  assert.deepEqual(sequence(after), [6, 6500, 6, 4, 6500]);
});

test("reject missing, malformed, reordered or contradictory evidence", () => {
  assert.equal(validCapture(null), false);
  const mutations = [
    x => x.schema_version++,
    x => x.checks.clean_full_refresh = false,
    x => x.boundaries.reverse(),
    x => x.boundaries[0].acknowledged_receipts++,
    x => x.boundaries[1].manifest_sha256 = x.boundaries[0].manifest_sha256,
    x => x.boundaries[0].dbt_net_cents -= 500,
    x => x.boundaries[1].utc_day = "2026-11-24",
  ];
  for (const mutate of mutations) {
    const bad = structuredClone(capture);
    mutate(bad);
    assert.equal(validCapture(bad), false);
  }
});
