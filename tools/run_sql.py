"""Submit Flink SQL files to Confluent Cloud, statement by statement, in order.

  uv run python -m tools.run_sql sql/01-source-tables.sql [more.sql ...]

Statements are split on ';' at line end. Each is submitted with a stable name derived from the file,
so a rerun reports "already exists" instead of duplicating a running job.
"""

import argparse
import re
import sys
import time
from pathlib import Path

import requests

from tools.card import load_card


def split_statements(text: str) -> list[str]:
    body = "\n".join(line for line in text.splitlines() if not line.strip().startswith("--"))
    return [s.strip() for s in re.split(r";\s*(?:\n|$)", body) if s.strip()]


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    ap = argparse.ArgumentParser()
    ap.add_argument("files", nargs="+")
    ap.add_argument("--creds")
    ap.add_argument("--replace", action="store_true", help="delete an existing statement of the same name first")
    args = ap.parse_args()
    c = load_card(args.creds)
    base = (f"{c['F1_FLINK_REST_ENDPOINT'].rstrip('/')}/sql/v1/organizations/{c['F1_ORGANIZATION_ID']}"
            f"/environments/{c['F1_ENVIRONMENT_ID']}/statements")
    auth = (c["F1_FLINK_API_KEY"], c["F1_FLINK_API_SECRET"])
    for file in args.files:
        stem = re.sub(r"[^a-z0-9-]", "-", Path(file).stem.lower())
        for i, sql in enumerate(split_statements(Path(file).read_text(encoding="utf-8")), 1):
            name = f"tcg-{stem}-{i}"[:72].strip("-")
            body = {"name": name, "spec": {"statement": sql, "compute_pool_id": c["F1_COMPUTE_POOL_ID"],
                    "properties": {"sql.current-catalog": c["F1_CATALOG"], "sql.current-database": c["F1_DATABASE"]}}}
            if args.replace:  # stop and delete the previous job of the same name first
                requests.delete(f"{base}/{name}", auth=auth, timeout=30)
                for _ in range(30):
                    if requests.get(f"{base}/{name}", auth=auth, timeout=30).status_code == 404:
                        break
                    time.sleep(2)
            r = requests.post(base, json=body, auth=auth, timeout=30)
            if r.status_code == 409:
                phase = requests.get(f"{base}/{name}", auth=auth, timeout=30).json()["status"]["phase"]
                if phase in ("FAILED", "STOPPED"):
                    sys.exit(f"✗ {name}: an earlier run is {phase}; rerun with --replace")
                print(f"= {name}: already exists ({phase})")
                continue
            if r.status_code >= 400:
                sys.exit(f"✗ {name}: {r.status_code} {r.text[:500]}")
            # A continuous job (CREATE TABLE ... AS SELECT) is ready when RUNNING; DDL only when COMPLETED.
            is_job = re.search(r"\bAS\s+(SELECT|WITH)\b", sql, re.IGNORECASE)
            ready = {"COMPLETED", "FAILED", "STOPPED"} | ({"RUNNING"} if is_job else set())
            for _ in range(90):
                st = requests.get(f"{base}/{name}", auth=auth, timeout=30).json()["status"]
                if st["phase"] in ready:
                    break
                time.sleep(2)
            print(f"{'✓' if st['phase'] != 'FAILED' else '✗'} {name}: {st['phase']} {st.get('detail', '')[:400]}")
            if st["phase"] == "FAILED":
                sys.exit(1)


if __name__ == "__main__":
    main()
