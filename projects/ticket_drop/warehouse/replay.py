"""Warehouse replay drill. DuckDB by default, opt-in Snowflake scratch session."""
import argparse
from dataclasses import dataclass
from hashlib import sha256
import json
from uuid import uuid4

PAYLOAD_COLS = "event_id, event_kind, cents, effective_at"
TYPES = "event_id VARCHAR NOT NULL, event_kind VARCHAR NOT NULL, cents BIGINT NOT NULL, effective_at VARCHAR NOT NULL"

SALE_65 = ("sale-65", "sale", 6500, "2026-11-01T23:05:00Z")
SALE_30 = ("sale-30", "sale", 3000, "2026-11-01T23:07:00Z")
REFUND = ("refund-30", "refund", -3000, "2026-11-01T23:06:00Z")


class GateError(ValueError):
    pass


class InjectedStop(RuntimeError):
    pass


@dataclass(frozen=True)
class Manifest:
    prior: int
    end: int
    digest: str


class Drill:
    def __init__(self, cursor):
        self.cursor = cursor
        prefix = "MD_" + uuid4().hex.upper() + "_"
        self.raw, self.target, self.progress = (prefix + x for x in ("RAW", "CANONICAL", "PROGRESS"))
        # DDL is deliberately outside the publication transaction.
        self.exec(f"CREATE TEMPORARY TABLE {self.raw} (seq BIGINT NOT NULL, {TYPES})")
        self.exec(f"CREATE TEMPORARY TABLE {self.target} ({TYPES})")
        self.exec(f"CREATE TEMPORARY TABLE {self.progress} (upto BIGINT NOT NULL, applied_hash VARCHAR NOT NULL)")
        self.exec(f"INSERT INTO {self.progress} VALUES (0, '')")

    def exec(self, sql, params=()):
        return self.cursor.execute(sql, params) if params else self.cursor.execute(sql)

    def head(self):
        rows = self.exec(f"SELECT upto,applied_hash FROM {self.progress}").fetchall()
        if len(rows) != 1:
            raise GateError("progress row cardinality changed")
        return rows[0]

    def land(self, seq, row):
        self.exec(f"INSERT INTO {self.raw} VALUES (?,?,?,?,?)", (seq, *row))

    def bounded(self, prior, end):
        return self.exec(
            f"SELECT seq,{PAYLOAD_COLS} FROM {self.raw} WHERE seq>? AND seq<=? ORDER BY seq",
            (prior, end),
        ).fetchall()

    @staticmethod
    def digest(rows):
        return sha256(json.dumps(rows, separators=(",", ":")).encode()).hexdigest()

    def manifest(self, prior, end):
        if type(prior) is not int or type(end) is not int or not 0 <= prior < end:
            raise GateError("invalid range")
        return Manifest(prior, end, self.digest(self.bounded(prior, end)))

    def rows(self):
        return self.exec(f"SELECT {PAYLOAD_COLS} FROM {self.target} ORDER BY event_id").fetchall()

    def publish(self, manifest, *, fail_before_cursor=False):
        prior, end, digest = manifest.prior, manifest.end, manifest.digest
        self.exec("BEGIN")
        try:
            rows = self.bounded(prior, end)
            if [r[0] for r in rows] != list(range(prior + 1, end + 1)) or self.digest(rows) != digest:
                raise GateError("manifest interval has a gap, duplicate sequence, or changed input")
            current = self.head()
            if current == (end, digest):
                self.exec("ROLLBACK")
                return "already applied"
            if current[0] != prior:
                raise GateError("manifest predecessor is no longer current")

            existing_rows = self.rows()
            expected = {r[0]: r for r in existing_rows}
            if len(expected) != len(existing_rows):
                raise GateError("target already contains duplicate business keys")
            for _, *payload in rows:
                payload = tuple(payload)
                if expected.setdefault(payload[0], payload) != payload:
                    raise GateError(f"conflicting immutable payload for {payload[0]}")
            self.exec(f"""
                MERGE INTO {self.target} AS t USING (
                    SELECT {PAYLOAD_COLS} FROM {self.raw}
                    WHERE seq > ? AND seq <= ?
                    QUALIFY ROW_NUMBER() OVER(PARTITION BY event_id ORDER BY seq) = 1
                ) AS s ON t.event_id=s.event_id
                WHEN NOT MATCHED THEN INSERT ({PAYLOAD_COLS})
                VALUES (s.event_id,s.event_kind,s.cents,s.effective_at)
                """, (prior, end))
            if self.rows() != sorted(expected.values()):
                raise GateError("exact canonical row reconciliation failed")
            if fail_before_cursor:
                raise InjectedStop("interrupted after merge and before cursor write")
            changed = self.exec(
                f"UPDATE {self.progress} SET upto=?, applied_hash=? WHERE upto=? AND applied_hash=?",
                (end, digest, *current),
            ).fetchone()
            if changed is None or changed[0] != 1 or self.head() != (end, digest):
                raise GateError("progress fence failed")
            self.exec("COMMIT")
        except BaseException:
            self.exec("ROLLBACK")
            raise
        return "published"

    def naive_duplicate_insert(self):
        """Exhibit the documented unmatched-source INSERT behavior in an empty TEMP table."""
        shadow = self.target + "_BAD"
        self.exec(f"CREATE TEMPORARY TABLE {shadow} ({TYPES})")
        self.exec(f"""
            MERGE INTO {shadow} AS t USING (
                SELECT {PAYLOAD_COLS} FROM {self.raw} WHERE seq IN (1,2,4,5,6)
            ) AS s ON t.event_id=s.event_id
            WHEN NOT MATCHED THEN INSERT ({PAYLOAD_COLS})
            VALUES (s.event_id,s.event_kind,s.cents,s.effective_at)
            """)
        return self.exec(f"SELECT {PAYLOAD_COLS} FROM {shadow} ORDER BY event_id").fetchall()


def audit(rows):
    gross = sum(r[2] for r in rows if r[1] == "sale")
    refunds = -sum(r[2] for r in rows if r[1] == "refund")
    return len(rows), len({r[0] for r in rows}), gross, refunds, gross - refunds


def show(label, rows, checkpoint):
    count, distinct, gross, refunds, net = audit(rows)
    print(f"{label}: rows={count}, distinct={distinct}, gross=${gross/100:.2f}, "
          f"refunds=${refunds/100:.2f}, net=${net/100:.2f}, cursor={checkpoint}")
    print("  event IDs:", ", ".join(r[0] for r in rows))


def require(actual, expected):
    if actual != expected:
        raise RuntimeError(f"Expected {expected!r}; got {actual!r}")


def main_drill(d):
    for seq, row in enumerate((SALE_65, SALE_30, SALE_30), 1):
        d.land(seq, row)
    d.publish(d.manifest(0, 3))
    original = sorted([SALE_65, SALE_30])
    require(d.rows(), original)
    show("1. Duplicate in the initial batch deduped", d.rows(), d.head()[0])
    d.land(4, REFUND)
    late = d.manifest(3, 4)
    try:
        d.publish(late, fail_before_cursor=True)
    except InjectedStop:
        pass
    else:
        raise RuntimeError("interruption was not injected")
    require(d.head()[0], 3)
    require(d.rows(), original)
    show("2. Interrupted late refund rolled back", d.rows(), d.head()[0])
    require(d.publish(late), "published")
    require(d.publish(late), "already applied")
    canonical = sorted([SALE_65, SALE_30, REFUND])
    require(d.rows(), canonical)
    show("3. Retry publishes the refund exactly once", d.rows(), d.head()[0])
    d.land(5, REFUND)
    d.land(6, SALE_30)
    require(d.publish(d.manifest(4, 6)), "published")
    bad = d.naive_duplicate_insert()
    require(audit(bad), (5, 3, 12500, 6000, 6500))
    require(d.rows(), canonical)
    require(audit(d.rows()), (3, 3, 9500, 3000, 6500))
    show("4a. Wrong (raw merge into empty scratch target)", bad, "n/a")
    show("4b. Correct (paired replay is a no-op on rows)", d.rows(), d.head()[0])
    d.land(7, (*REFUND[:2], -3001, REFUND[3]))
    try:
        d.publish(d.manifest(6, 7))
    except GateError as exc:
        require(str(exc), "conflicting immutable payload for refund-30")
    else:
        raise RuntimeError("conflicting refund was accepted")
    require(d.head()[0], 6)
    require(d.rows(), canonical)
    show("5. Collision rejected without moving the cursor", d.rows(), d.head()[0])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snowflake-profile", metavar="NAME", help="explicit opt-in, can use warehouse credits")
    args = parser.parse_args()
    if args.snowflake_profile:
        import snowflake.connector
        conn = snowflake.connector.connect(connection_name=args.snowflake_profile, paramstyle="qmark",
                                           autocommit=True,
                                           session_parameters={"STATEMENT_TIMEOUT_IN_SECONDS": 60,
                                                               "QUERY_TAG": "MIDNIGHT_DROP_SYNTHETIC"})
        engine = "Snowflake"
    else:
        import duckdb
        conn = duckdb.connect(":memory:")
        engine = "DuckDB reference; Snowflake not exercised"
    try:
        print("Engine:", engine)
        main_drill(Drill(conn.cursor()))
    finally:
        conn.close()


if __name__ == "__main__":
    main()
