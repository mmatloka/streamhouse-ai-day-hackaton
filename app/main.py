"""My trip: a passenger's live status, read from Lightning Tables.

  uv run python -m app.main            # http://localhost:8002

Reads `passenger_updates` (and the network view from `train_eta` / `connection_decisions`) with the
Lightning Query API, using the RTCE key on the credential card. Lightning returns every version of a
row, so the app keeps the newest per booking and kind, from the latest generator run only.
"""

from __future__ import annotations

import re
import sys
from datetime import UTC, datetime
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


def _newest_per_kind(rows: list[dict], run_id: str | None) -> dict[str, dict]:
    if not rows:
        return {}
    run_id = run_id or max(rows, key=lambda r: r["updated_at"])["run_id"]
    newest: dict[str, dict] = {}
    for row in sorted((r for r in rows if r["run_id"] == run_id), key=lambda r: r["updated_at"]):
        newest[row["kind"]] = row
    return newest


ETA_QUERY = (
    "SELECT train_id, run_id, route, next_station, predicted_delay_min, km_to_next_station, predicted_arrival, measured_at "
    "FROM train_eta ORDER BY measured_at DESC LIMIT 30"
)


def _current_run(etas: list[dict]) -> str | None:
    """The generator run the trains are reporting now: the run of the newest measurement."""
    if not etas:
        return None
    return max(etas, key=lambda r: r.get("measured_at") or r.get("updated_at") or "")["run_id"]


WALK_TO_TAXI_MIN = {"Warszawa Centralna": 6, "Poznań Główny": 4, "Katowice": 3}
# Synthetic home districts per station: (district, drive minutes)
HOMES = {
    "Warszawa Centralna": [("Mokotów", 18), ("Żoliborz", 14), ("Wilanów", 27), ("Praga-Południe", 16)],
    "Poznań Główny": [("Jeżyce", 11), ("Wilda", 9), ("Rataje", 15)],
    "Katowice": [("Ligota", 13), ("Brynów", 10), ("Bogucice", 8)],
}


# Synthetic timetable: where each train runs (origin, terminus)
TRAIN_ROUTES = {
    "VR 3510": ("Gdańsk Główny", "Warszawa Centralna"), "VR 1402": ("Warszawa Centralna", "Kraków Główny"),
    "VR 6120": ("Kraków Główny", "Zakopane"), "VR 2210": ("Szczecin Główny", "Poznań Główny"),
    "VR 4417": ("Poznań Główny", "Wrocław Główny"), "VR 5730": ("Wrocław Główny", "Katowice"),
    "VR 6305": ("Olsztyn Główny", "Warszawa Centralna"), "VR 1680": ("Warszawa Centralna", "Lublin Główny"),
    "VR 2840": ("Kraków Płaszów", "Katowice"),
}

# Demo passengers, one per kind of journey in the scenario
PASSENGERS = [
    {"booking_id": "VR-1001", "story": "Gdańsk → Kraków, changes at Warszawa: VR 3510 is late, does VR 1402 wait?"},
    {"booking_id": "VR-1079", "story": "Warszawa → Zakopane, changes at Kraków: knock-on of VR 1402 waiting"},
    {"booking_id": "VR-1244", "story": "Olsztyn → Lublin, changes at Warszawa: VR 6305 breaks down, connection missed"},
    {"booking_id": "VR-1296", "story": "Warszawa → Lublin on VR 1680: does my train wait for the broken-down one?"},
    {"booking_id": "VR-1039", "story": "Gdańsk → Warszawa, then a taxi home: surge-aware taxi agent"},
    {"booking_id": "VR-1169", "story": "Szczecin → Wrocław, changes at Poznań: everything on time"},
    {"booking_id": "VR-1356", "story": "Kraków Płaszów → Katowice, then a taxi home"},
]


def _itinerary(trip_row: dict | None) -> dict | None:
    if not trip_row or trip_row.get("leg1_train") not in TRAIN_ROUTES:
        return None
    leg1 = trip_row["leg1_train"]
    origin, terminus = TRAIN_ROUTES[leg1]
    legs = [{"train": leg1, "from": origin, "to": trip_row.get("transfer_station") or terminus}]
    leg2 = trip_row.get("leg2_train")
    if leg2 in TRAIN_ROUTES:
        legs.append({"train": leg2, "from": trip_row["transfer_station"], "to": TRAIN_ROUTES[leg2][1]})
    return {"from": legs[0]["from"], "to": legs[-1]["to"], "legs": legs}


def _home(booking_id: str, station: str) -> tuple[str, int]:
    homes = HOMES[station]
    return homes[int(booking_id[3:]) % len(homes)]


def _utc(value: str) -> datetime:
    """Lightning returns TIMESTAMP(3) as 'YYYY-MM-DD HH:MM:SS[.fff]' in UTC."""
    return datetime.fromisoformat(str(value).replace(" ", "T")).replace(tzinfo=UTC)


def _newest(rows: list[dict], run_id: str | None, key: str = "updated_at") -> dict | None:
    rows = [r for r in rows if run_id is None or r.get("run_id") == run_id]
    return max(rows, key=lambda r: r.get(key) or "") if rows else None


def _optional(fn):
    """Taxi and trip lookups are extras: a table without Lightning yet must not break the trip view."""
    try:
        return fn()
    except requests.RequestException:
        return None


def create_app(lightning, publisher=None) -> FastAPI:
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
        if not BOOKING_ID.fullmatch(booking_id):
            raise HTTPException(400, "Booking IDs look like VR-1001")
        rows = lightning.query(
            "SELECT booking_id, passenger_name, run_id, train_id, kind, message, delay_min, decision, updated_at "
            f"FROM passenger_updates WHERE booking_id = '{booking_id}' ORDER BY updated_at DESC LIMIT 50"
        )
        etas = lightning.query(ETA_QUERY)
        run_id = _current_run(etas)
        updates = _newest_per_kind(rows, run_id)
        if not updates:
            raise HTTPException(404, f"No live updates for {booking_id} yet")
        first = next(iter(updates.values()))
        pickup = _optional(lambda: _newest(lightning.query(
            "SELECT booking_id, run_id, message, pickup_at, home_eta, delay_min, updated_at "
            f"FROM taxi_pickups WHERE booking_id = '{booking_id}' ORDER BY updated_at DESC LIMIT 20"
        ), run_id))
        decision = _optional(lambda: _newest(lightning.query(
            "SELECT booking_id, run_id, decision, book_at, driver_waits_min, fare_pln, home_area, message, reasoning, "
            f"requested_at FROM taxi_decisions WHERE booking_id = '{booking_id}' ORDER BY requested_at DESC LIMIT 10"
        ), run_id, key="requested_at"))
        taxi = {"pickup": pickup, "decision": decision} if pickup or decision else None
        trip_row = _trip_row(booking_id, run_id)
        journey = _optional(lambda: _newest(lightning.query(
            "SELECT booking_id, run_id, route_summary, headline, waits, final_delay_min, updated_at "
            f"FROM journey_forecast WHERE booking_id = '{booking_id}' ORDER BY updated_at DESC LIMIT 20"
        ), run_id))
        return {"booking_id": booking_id, "passenger_name": first["passenger_name"], "updates": updates,
                "itinerary": _itinerary(trip_row), "journey": journey, "taxi": taxi,
                "taxi_eligible": _taxi_target(trip_row, run_id, etas) is not None}

    def _trip_row(booking_id: str, run_id: str | None) -> dict | None:
        return _optional(lambda: _newest(lightning.query(
            "SELECT booking_id, run_id, leg1_train, transfer_station, leg2_train "
            f"FROM passenger_trips WHERE booking_id = '{booking_id}' LIMIT 20"
        ), run_id, key="run_id"))

    def _taxi_target(trip_row: dict | None, run_id: str | None, etas: list[dict]) -> dict | None:
        """The tracked train the passenger's journey ends on, or None when the trip continues elsewhere."""
        if not trip_row or trip_row.get("leg2_train") or not trip_row.get("leg1_train"):
            return None
        eta = next((e for e in etas if e["run_id"] == run_id and e["train_id"] == trip_row["leg1_train"]), None)
        if not eta or eta["next_station"] not in WALK_TO_TAXI_MIN:
            return None
        return {"train_id": eta["train_id"], "station": eta["next_station"],
                "predicted_arrival": eta.get("predicted_arrival"), "delay_min": eta.get("predicted_delay_min")}

    @app.post("/api/taxi/{booking_id}", status_code=202)
    def order_taxi(booking_id: str) -> dict:
        if not BOOKING_ID.fullmatch(booking_id):
            raise HTTPException(400, "Booking IDs look like VR-1001")
        etas = lightning.query(ETA_QUERY)
        run_id = _current_run(etas)
        target = _taxi_target(_trip_row(booking_id, run_id), run_id, etas)
        if target is None or publisher is None:
            raise HTTPException(409, "Taxi booking is offered for the last train of your trip while it is on its way")
        home_area, drive_min = _home(booking_id, target["station"])
        publisher.send("taxi_requests", booking_id, {
            "booking_id": booking_id, "train_id": target["train_id"], "station": target["station"],
            "walk_min": WALK_TO_TAXI_MIN[target["station"]], "home_area": home_area, "drive_min": drive_min,
            "predicted_arrival": _utc(target["predicted_arrival"]), "delay_min": float(target["delay_min"] or 0),
            "run_id": run_id, "requested_at": datetime.now(UTC),
        })
        publisher.flush()
        return {"status": "requested", "train_id": target["train_id"], "station": target["station"], "home_area": home_area}

    @app.get("/api/passengers")
    def passengers() -> list[dict]:
        return PASSENGERS

    @app.get("/api/network")
    def network() -> dict:
        etas = lightning.query(ETA_QUERY)
        run_id = _current_run(etas)
        decisions = [
            d for d in lightning.query(
                "SELECT connection_id, run_id, station, feeder_train, connecting_train, decision, hold_minutes, "
                "feeder_delay_min, transfer_message, reasoning, measured_at FROM connection_decisions "
                "ORDER BY measured_at DESC LIMIT 40"
            )
            if d["run_id"] == run_id
        ][:8]
        taxi_decisions = [
            d for d in _optional(lambda: lightning.query(
                "SELECT booking_id, run_id, station, decision, driver_waits_min, fare_pln, home_area, reasoning, requested_at "
                "FROM taxi_decisions ORDER BY requested_at DESC LIMIT 20"
            )) or []
            if d.get("run_id") == run_id
        ][:4]
        trains: dict[str, dict] = {}
        for row in etas:
            if row["run_id"] == run_id:
                trains.setdefault(row["train_id"], row)
        return {"trains": list(trains.values()), "latest_decision": decisions[0] if decisions else None,
                "decisions": decisions, "taxi_decisions": taxi_decisions}

    return app


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    card = load_card(sys.argv[1] if len(sys.argv) > 1 else None)
    print("My trip: http://localhost:8002")
    from generator.produce import Publisher

    uvicorn.run(create_app(Lightning(card), Publisher(card)), host="127.0.0.1", port=8002, log_level="warning")


if __name__ == "__main__":
    main()
