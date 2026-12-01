"""My trip: a passenger's live status, read from Lightning Tables.

  uv run python -m app.main            # http://localhost:8002

Reads `passenger_updates` (and the network view from `train_eta` / `connection_decisions`) with the
Lightning Query API, using the RTCE key on the credential card. Lightning returns every version of a
row, so the app keeps the newest per booking and kind, from the latest generator run only.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

import requests
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse

from tools.card import load_card

BOOKING_ID = re.compile(r"^VR-\d{4}$")
STATIC = Path(__file__).parent / "static"


class Lightning:
    def __init__(self, card: dict[str, str]):
        self.url = f"https://sql.{card['F1_REGION']}.aws.confluent.cloud/query/v1alpha1"
        self.auth = (card["F1_RTCE_API_KEY"], card["F1_RTCE_API_SECRET"])
        self.catalog, self.database = card["F1_ENVIRONMENT_ID"], card["F1_CLUSTER_ID"]

    def query(self, sql: str) -> list[dict]:
        r = requests.post(self.url, auth=self.auth, timeout=20,
                          json={"catalog_name": self.catalog, "database_name": self.database, "query": sql})
        r.raise_for_status()
        result = r.json()["result"]
        names = [str(c["name"]).lower() for c in result["schema"]["columns"]]
        return [dict(zip(names, row, strict=False)) for row in result.get("data") or []]


def _newest_per_kind(rows: list[dict]) -> dict[str, dict]:
    if not rows:
        return {}
    latest_run = max(rows, key=lambda r: r["updated_at"])["run_id"]
    newest: dict[str, dict] = {}
    for row in sorted((r for r in rows if r["run_id"] == latest_run), key=lambda r: r["updated_at"]):
        newest[row["kind"]] = row
    return newest


def create_app(lightning) -> FastAPI:
    app = FastAPI(title="Vistula Rail — My trip")

    @app.exception_handler(requests.RequestException)
    def lightning_down(_request, exc: requests.RequestException) -> JSONResponse:
        detail = "Live data is unavailable: is Lightning enabled on passenger_updates, train_eta and connection_decisions?"
        return JSONResponse({"detail": detail, "error": str(exc)[:200]}, status_code=503)

    @app.get("/")
    def index() -> FileResponse:
        return FileResponse(STATIC / "index.html")

    @app.get("/api/trip/{booking_id}")
    def trip(booking_id: str) -> dict:
        if not BOOKING_ID.match(booking_id):
            raise HTTPException(400, "Booking IDs look like VR-1001")
        rows = lightning.query(
            "SELECT booking_id, passenger_name, run_id, train_id, kind, message, delay_min, decision, updated_at "
            f"FROM passenger_updates WHERE booking_id = '{booking_id}' ORDER BY updated_at DESC LIMIT 50"
        )
        updates = _newest_per_kind(rows)
        if not updates:
            raise HTTPException(404, f"No live updates for {booking_id} yet")
        first = next(iter(updates.values()))
        return {"booking_id": booking_id, "passenger_name": first["passenger_name"], "updates": updates}

    @app.get("/api/network")
    def network() -> dict:
        etas = lightning.query(
            "SELECT train_id, run_id, route, next_station, predicted_delay_min, km_to_next_station, measured_at "
            "FROM train_eta ORDER BY measured_at DESC LIMIT 30"
        )
        decisions = lightning.query(
            "SELECT connection_id, run_id, station, feeder_train, connecting_train, decision, hold_minutes, "
            "feeder_delay_min, reasoning, measured_at FROM connection_decisions ORDER BY measured_at DESC LIMIT 5"
        )
        trains: dict[str, dict] = {}
        for row in etas:
            trains.setdefault(row["train_id"], row)
        return {"trains": list(trains.values()), "latest_decision": decisions[0] if decisions else None}

    return app


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    card = load_card(sys.argv[1] if len(sys.argv) > 1 else None)
    print("My trip: http://localhost:8002")
    uvicorn.run(create_app(Lightning(card)), host="127.0.0.1", port=8002, log_level="warning")


if __name__ == "__main__":
    main()
