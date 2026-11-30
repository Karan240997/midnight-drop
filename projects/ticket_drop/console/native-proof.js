/* A data contract and view for a captured broker-backed run, not a simulator. */
(() => {
  "use strict";
  const expectedKeys = "acknowledged_receipts broker_next_offset canonical_events dbt_net_cents gross_cents manifest_sha256 refund_cents sqlite_net_cents utc_day".split(" ");
  function validCapture(capture) {
    if (capture?.schema_version !== 1 || capture.capture_kind !== "native_local_replay" ||
        capture.checks?.empty_replay !== true || capture.checks?.clean_full_refresh !== true ||
        !Array.isArray(capture.boundaries) || capture.boundaries.length !== 2) return false;
    const ordered = capture.boundaries.every((row, i) => {
      if (!row || !expectedKeys.every(key => Object.hasOwn(row, key))) return false;
      const nums = expectedKeys.filter(key => !["manifest_sha256", "utc_day"].includes(key));
      return nums.every(key => Number.isSafeInteger(row[key]) && row[key] >= 0) &&
        typeof row.utc_day === "string" && /^\d{4}-\d{2}-\d{2}$/.test(row.utc_day) &&
        typeof row.manifest_sha256 === "string" && /^[a-f0-9]{64}$/.test(row.manifest_sha256) &&
        row.broker_next_offset === [4, 6][i] &&
        row.acknowledged_receipts === row.broker_next_offset &&
        row.canonical_events <= row.acknowledged_receipts &&
        row.dbt_net_cents === row.gross_cents - row.refund_cents;
    });
    if (!ordered) return false;
    const [crash, recovered] = capture.boundaries;
    return crash.sqlite_net_cents < crash.dbt_net_cents &&
      recovered.sqlite_net_cents === recovered.dbt_net_cents &&
      crash.sqlite_net_cents === recovered.sqlite_net_cents &&
      crash.utc_day === recovered.utc_day &&
      recovered.canonical_events > crash.canonical_events &&
      recovered.manifest_sha256 !== crash.manifest_sha256;
  }

  function showProof(document, capture) {
    const container = document.getElementById("native-proof-content");
    const status = document.getElementById("native-proof-status");
    if (!validCapture(capture)) {
      status.textContent = "No valid native capture loaded. Open the reproduction instructions below.";
      return;
    }
    const fields = [
      ["Kafka next offset", "broker_next_offset"],
      ["SQLite committed net", "sqlite_net_cents"],
      ["Acknowledged receipts", "acknowledged_receipts"],
      ["dbt canonical events", "canonical_events"],
      ["dbt UTC-day net", "dbt_net_cents"],
    ];
    const money = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
    const buttons = document.querySelectorAll("[data-native-boundary]");
    function show(i) {
      const row = capture.boundaries[i];
      const rows = fields.map(([label, key]) => {
        const card = document.createElement("div");
        const title = document.createElement("span");
        const value = document.createElement("strong");
        title.textContent = label;
        value.textContent = key.endsWith("_cents") ? money.format(row[key] / 100) : row[key];
        if (key === "dbt_net_cents") card.className = "accent";
        card.append(title, value);
        return card;
      });
      document.getElementById("native-proof-metrics").replaceChildren(...rows);
      document.getElementById("native-proof-caption").textContent = i === 0
        ? "The refund is durable in SQLite but its offset is unacknowledged. Only the broker-acknowledged prefix enters dbt."
        : "Kafka advances past the replayed refund and its later duplicate delivery. dbt counts the business refund once.";
      const date = document.getElementById("native-proof-day");
      date.textContent = row.utc_day;
      date.dateTime = row.utc_day;
      document.getElementById("native-proof-digest").textContent = row.manifest_sha256;
      buttons.forEach((button, j) => button.setAttribute("aria-pressed", String(i === j)));
    }
    buttons.forEach((button, i) => button.addEventListener("click", () => show(i)));
    container.hidden = false;
    status.hidden = true;
    show(0);
  }

  if (typeof module !== "undefined") module.exports = { validCapture };
  if (typeof document !== "undefined") showProof(document, globalThis.midnightNativeCapture);
})();
