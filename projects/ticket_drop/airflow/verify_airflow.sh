#!/usr/bin/env bash
# Uses only the Python environment on PATH, and fresh private temp state.
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
tmp="$(mktemp -d)"
trap 'rm -rf -- "$tmp"' EXIT
export PYTHONPATH="$PWD/dags${PYTHONPATH:+:$PYTHONPATH}"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export MIDNIGHT_DROP_DB="$tmp/serving.sqlite"
run() {
    local expect="$1" day="$2" cutoff="$3" rc=0
    shift 3
    # Fresh metadata permits deterministic runs for the same logical date with
    # different run_conf. The business store remains unchanged between runs.
    AIRFLOW_HOME="$(mktemp -d "$tmp/meta.XXXXXX")"
    export AIRFLOW_HOME
    airflow db migrate >"$AIRFLOW_HOME/migrate.log" 2>&1 || {
        cat "$AIRFLOW_HOME/migrate.log" >&2
        return 1
    }
    python run_dag.py "$day" "$cutoff" "$@" >"$AIRFLOW_HOME/run.log" 2>&1 || rc=$?
    if [[ "$expect" == "success" && "$rc" != 0 ]] ||
       [[ "$expect" == "failed" && "$rc" != 1 ]] ||
       ! grep -Fx "RESULT $day cutoff=$cutoff state=$expect" "$AIRFLOW_HOME/run.log"; then
        cat "$AIRFLOW_HOME/run.log" >&2
        return 1
    fi
}
headline() {
    python - "$@" <<'PY'
import os
import sys
from midnight_store import served
day, cutoff, cents, count = sys.argv[1:]
result = served(os.environ["MIDNIGHT_DROP_DB"], day)
if result != (int(cutoff), int(cents), int(count)):
    raise SystemExit(f"Unexpected serving result for {day}: {result}")
print(f"Readers see {day} cutoff={cutoff}, net=${int(cents)/100:.2f}, {count} unique events")
PY
}
run success 2026-11-01 4
headline 2026-11-01 4 9500 4
run failed 2026-11-01 7 --fail-gate
grep -F 'publication quality gate rejected staged revision' "$AIRFLOW_HOME/run.log" >/dev/null
headline 2026-11-01 4 9500 4
run success 2026-11-01 7
headline 2026-11-01 7 6500 5
run success 2026-11-01 7
headline 2026-11-01 7 6500 5
run failed 2026-11-01 4
grep -F 'stale publication would roll back the serving revision' "$AIRFLOW_HOME/run.log" >/dev/null
headline 2026-11-01 7 6500 5
run success 2026-11-02 7
headline 2026-11-02 7 1200 1
run success 2026-03-08 7
headline 2026-03-08 7 0 0
