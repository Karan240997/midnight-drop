"use strict";
const desk = globalThis.Incident;
const get = (id) => document.getElementById(id);
const value = (n) => n === null ? "—" : String(n);
const money = (c) => c === null ? "—" : "$" + (c/100).toFixed(2);
let stage = "idle";
let replays = 0;
function render() {
  const s = desk.snapshot(stage);
  get("committed").textContent = value(s.committed);
  get("offset").textContent = value(s.offset);
  get("staged").textContent = money(s.staged);
  get("served").textContent = money(s.served);
  get("stage-title").textContent = s.title;
  get("note").textContent = s.note + (replays ? " Simulated repeat clicks: " + replays + "." : "");
  get("advance").textContent = s.next;
}
get("advance").disabled = false;
get("reset").disabled = false;
get("advance").addEventListener("click", () => {
  if (stage === "published") replays++;
  stage = desk.next(stage);
  render();
});
get("reset").addEventListener("click", () => {
  stage = "idle";
  replays = 0;
  get("audit").open = false;
  render();
});
const [a, b] = desk.compare();
get("net-a").textContent = money(a.net);
get("net-b").textContent = money(b.net);
const comparisons = [
  ["Stored rows", a.rows, b.rows],
  ["Distinct IDs", a.distinct, b.distinct],
  ["Gross sales", money(a.gross), money(b.gross)],
  ["Refunds", money(a.refunds), money(b.refunds)],
  ["Applied cursor", "None", "6"],
  ...Object.keys(b.counts).sort().map(id => [id, a.counts[id], b.counts[id]])
];
const body = get("audit-body");
body.replaceChildren();
for (const [label, ...values] of comparisons) {
  const row = document.createElement("tr");
  const heading = document.createElement("th");
  heading.scope = "row";
  heading.textContent = label;
  row.append(heading);
  for (const n of values) {
    const cell = document.createElement("td");
    cell.textContent = n;
    row.append(cell);
  }
  body.append(row);
}
render();
