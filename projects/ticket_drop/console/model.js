/* Deterministic browser simulation; this does not run any data engine. */
(function (root) {
  "use strict";
  const stages = ["idle", "crash", "replayed", "gated", "published"];
  const board = [
    { title: "Before the crash", committed: 3, offset: null, served: 9500, staged: null, next: "Crash before Kafka ACK", note: "The serving snapshot is already $95. The broker's next offset is 3." },
    { title: "Sink committed. ACK missing.", committed: 3, offset: 3, served: 9500, staged: null, next: "Restart and replay", note: "The sink has the event, but Kafka still points to offset 3. The offset is the next record to consume." },
    { title: "Same offset. Same revenue.", committed: 4, offset: 3, served: 9500, staged: null, next: "Stage refund and fail gate", note: "Restart rereads offset 3, and the event ID makes its ledger write a no-op. The next broker offset becomes 4." },
    { title: "Correction staged, not served", committed: null, offset: null, served: 9500, staged: 6500, next: "Retry and promote", note: "The $65 candidate did not pass publication. Readers still see the last approved $95. This step illustrates the separate Airflow fixture, not a connected pipeline." },
    { title: "The dashboard catches up", committed: null, offset: null, served: 6500, staged: 6500, next: "Replay same revision", note: "A corrected retry moves the serving pointer. Running it again leaves $65 unchanged." }
  ];
  const next = (id) => stages[Math.min(stages.indexOf(id) + 1, stages.length - 1)];
  const snapshot = (id) => ({...board[stages.indexOf(id)]});
  function totals(rows) {
    const counts = {};
    let gross = 0, refunds = 0;
    for (const [id, cents] of rows) {
      counts[id] = (counts[id] || 0) + 1;
      if (cents > 0) gross += cents; else refunds -= cents;
    }
    return { gross, refunds, net: gross - refunds, rows: rows.length, distinct: Object.keys(counts).length, counts };
  }
  const correct = [["sale-65", 6500], ["sale-30", 3000], ["refund-30", -3000]];
  const compare = () => [totals([...correct, correct[1], correct[2]]), totals(correct)];
  const api = { next, snapshot, compare };
  if (typeof module === "object" && module.exports) module.exports = api;
  else root.Incident = api;
})(globalThis);
