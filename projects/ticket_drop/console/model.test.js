"use strict";
const assert = require("node:assert/strict");
const test = require("node:test");
const fs = require("node:fs");
const vm = require("node:vm");
const model = require("./model.js");

test("Kafka keeps next offset 3 until the restart acknowledges the replay", () => {
  const crash = model.snapshot(model.next("idle"));
  assert.equal(crash.committed, 3);
  const replay = model.snapshot(model.next("crash"));
  assert.equal(replay.offset, 3);
  assert.equal(replay.committed, 4);
  assert.equal(replay.served, crash.served);
});

test("publication gate retains last good revenue; same revision is stable", () => {
  const gated = model.snapshot(model.next("replayed"));
  assert.equal(gated.staged, 6500);
  assert.equal(gated.served, 9500);
  assert.equal(gated.committed, null);
  assert.equal(model.snapshot(model.next("gated")).served, 6500);
  assert.equal(model.next("published"), "published");
});

test("equal net and distinct IDs do not certify row multiplicity", () => {
  const [bad, good] = model.compare();
  assert.equal(bad.net, good.net);
  assert.equal(bad.net, 6500);
  assert.equal(bad.distinct, good.distinct);
  assert.deepEqual([bad.rows, good.rows], [5, 3]);
  assert.deepEqual([bad.gross, good.gross, bad.refunds, good.refunds], [12500, 9500, 6000, 3000]);
  assert.equal(bad.counts["refund-30"], 2);
});

test("browser script wires steps, evidence table and reset to declared HTML IDs", () => {
  // Minimal DOM stub tests production JS wiring, not browser layout.
  function node() {
    return {
      handlers: {}, children: [], open: false,
      addEventListener(name, f) { this.handlers[name] = f; },
      append(child) { this.children.push(child); },
      replaceChildren() { this.children = []; }
    };
  }
  const html = fs.readFileSync(__dirname + "/index.html", "utf8");
  const declared = [...html.matchAll(/\bid="([^"]+)"/g)].map(m => m[1]);
  assert.equal(new Set(declared).size, declared.length);
  const ids = Object.fromEntries(declared.map(id => [id, node()]));
  const a = ids.advance;
  vm.runInNewContext(fs.readFileSync(__dirname + "/desk.js", "utf8"), {
    Incident: model,
    document: { getElementById: id => ids[id], createElement: node }
  });
  assert.equal(a.disabled, false);
  assert.equal(ids.served.textContent, "$95.00");
  for (let i = 0; i < 3; i++) a.handlers.click();
  assert.equal(ids.served.textContent, "$95.00");
  assert.equal(ids.staged.textContent, "$65.00");
  a.handlers.click();
  a.handlers.click();
  assert.equal(ids.served.textContent, "$65.00");
  assert.match(ids.note.textContent, /repeat clicks: 1/);
  assert.equal(ids["audit-body"].children.length, 8);
  ids.audit.open = true;
  ids.reset.handlers.click();
  assert.equal(ids.audit.open, false);
  assert.equal(ids.served.textContent, "$95.00");
  assert.equal(ids.committed.textContent, "3");
});
