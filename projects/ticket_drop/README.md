# Midnight Drop design notes

- **Grain:** one immutable business event per event ID, not one row per delivery.
  A duplicate identical payload is a no-op; reuse of an ID with different content
  aborts the batch rather than silently changing money.
- **Money:** positive integer USD cents plus an event type. The reference demo
  uses a single currency. No floating-point math. Net activity is counted on
  event day in UTC; attribution to sale day is a separate planned mart.
- **Time:** event time and delivery time mean different things. The fixture
  includes delivery order that does not match event time. The ledger can ingest
  a refund first; an unresolved refund is flagged instead of silently hiding it.
- **Durability:** this reference uses a SQLite transaction; a bad batch writes
  nothing. A Kafka consumer must commit offsets only after durable sink writes.
  A crash between those steps can cause redelivery. Event IDs make reprocessing
  safe here; this does not claim end-to-end exactly-once delivery.
- **Boundaries:** no inventory check, payment processing, currency conversion,
  refund authorization, or generic schema evolution in this slice. The total
  measures signed event activity, not settlement or general-ledger revenue.

See the [Kafka crash drill](KAFKA.md) for the tested single-broker version of this incident.

See [the dbt warehouse replay](dbt/README.md) for the bounded late-data drill.

See [the Airflow replay](airflow/README.md) for Chicago business days and atomic publication.

See [the Delta Lake recovery drill](delta/README.md) for update images, deletes and version fencing.

See [the warehouse reconciliation drill](warehouse/README.md) for equal-net duplicate detection.

Start the live walkthrough with [the local interview console](console/README.md).

See [Kafka-to-dbt integration](INTEGRATION.md) for the real local receipt-prefix and dated-mart proof.
