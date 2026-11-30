# Midnight Drop | Incident Desk

Open [index.html](index.html) in a desktop browser. It works directly from the repo or a downloaded copy of this folder. No network, npm install, server, login, or paid account. GitHub's HTML source view does not run the console. If opening from a downloaded copy, keep the three sibling assets with the HTML. Download the full project to use the links to underlying exercises.

## Two-minute interview walkthrough

1. **Crash before Kafka ACK.** Ask which offset comes back. Click restart. Offset 3 is delivered again; the broker's next offset moves to 4, but the $95 ledger does not change. Discuss the business event ID, not only offset commits.
2. **Stage a correction and fail publication.** The candidate says $65 while Finance still sees $95. Retry and promote, then click again to demonstrate an idempotent published revision. Ask whether an older attempt should be allowed to replace it.
3. **Which $65 should Finance trust?** Both cards show the same net and number of distinct event IDs. Reveal the reconciliation. One has five rows, the other three. Gross, refunds and per-ID counts tell the real story.
4. If asked for proof, follow the instructions in **What actually ran**. The underlying examples were separately run against Kafka, dbt/DuckDB, Airflow, delta-rs, and local SQL; the browser itself is not an engine and does not connect them. Cloud Snowflake and Databricks parity are not verified.

## Files and checks

- `index.html` is the screen and evidence links; `style.css` provides the responsive layout.
- `model.js` maps a synthetic sequence onto observed behaviors and calculates integer-cent reconciliation. The refund publication segment is modeled after the separate Airflow fixture.
- `desk.js` wires controls to the pure model; it makes no network requests or persistence calls.
- `node --test model.test.js` checks simulated transitions, exact arithmetic and DOM wiring. It does not verify browser layout.
