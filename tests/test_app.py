from fastapi.testclient import TestClient

from app.main import create_app


class FakeLightning:
    def __init__(self, rows):
        self.rows, self.queries = rows, []

    def query(self, sql):
        self.queries.append(sql)
        return self.rows


def _row(kind, updated_at, message, run_id="r12011040", **extra):
    return {"booking_id": "VR-1001", "passenger_name": "Anna Nowak", "run_id": run_id, "train_id": "VR 1402",
            "kind": kind, "message": message, "delay_min": 4.0, "decision": None, "updated_at": updated_at, **extra}


def test_newest_update_first():
    rows = [
        _row("TRAIN_STATUS", "2026-12-01 10:42:00.000", "old estimate"),
        _row("TRAIN_STATUS", "2026-12-01 10:44:00.000", "new estimate"),
        _row("CONNECTION", "2026-12-01 10:43:00.000", "VR 1402 holds", decision="HOLD"),
    ]
    body = TestClient(create_app(FakeLightning(rows))).get("/api/trip/VR-1001").json()
    assert body["passenger_name"] == "Anna Nowak"
    assert body["updates"]["TRAIN_STATUS"]["message"] == "new estimate"
    assert body["updates"]["CONNECTION"]["decision"] == "HOLD"


def test_only_latest_run_is_shown():
    rows = [
        _row("CONNECTION", "2026-12-01 10:10:00.000", "previous run", run_id="r12011000"),
        _row("TRAIN_STATUS", "2026-12-01 10:44:00.000", "this run"),
    ]
    body = TestClient(create_app(FakeLightning(rows))).get("/api/trip/VR-1001").json()
    assert set(body["updates"]) == {"TRAIN_STATUS"}


def test_unknown_booking_404():
    assert TestClient(create_app(FakeLightning([]))).get("/api/trip/VR-9999").status_code == 404


def test_rejects_malformed_booking_id_without_querying():
    fake = FakeLightning([])
    assert TestClient(create_app(fake)).get("/api/trip/x' OR '1'='1").status_code == 400
    assert fake.queries == []


class BrokenLightning:
    def query(self, sql):
        import requests

        raise requests.HTTPError("404 topic not enabled")


def test_lightning_unavailable_is_503_with_hint():
    r = TestClient(create_app(BrokenLightning())).get("/api/trip/VR-1001")
    assert r.status_code == 503
    assert "Lightning" in r.json()["detail"]


class RoutingLightning:
    """Answers train_eta queries with the current run, passenger_updates queries with mixed runs."""

    def __init__(self, current_run, rows):
        self.current_run, self.rows = current_run, rows

    def query(self, sql):
        if "FROM train_eta" in sql:
            return [{"train_id": "VR 3510", "run_id": self.current_run, "route": "x", "next_station": "y",
                     "predicted_delay_min": "1", "km_to_next_station": "3", "measured_at": "2026-12-01 11:20:00"}]
        if "FROM connection_decisions" in sql:
            return [{"run_id": "r12011040", "decision": "HOLD", "measured_at": "2026-12-01 11:00:00"}]
        return self.rows


def test_previous_run_decision_hidden_when_new_run_started():
    rows = [_row("DEPARTURE_CHANGE", "2026-12-01 11:00:00.000", "old run hold", decision="HOLD")]
    client = TestClient(create_app(RoutingLightning("r12011120", rows)))
    assert client.get("/api/trip/VR-1001").status_code == 404
    assert client.get("/api/network").json()["latest_decision"] is None


def test_scenario_run_id_has_seconds():
    from datetime import UTC, datetime

    from generator.scenario import Scenario

    assert Scenario(start=datetime(2026, 12, 1, 12, 0, 5, tzinfo=UTC)).run_id == "r1201120005"


class TaxiLightning(RoutingLightning):
    def __init__(self, trip, pickups=()):
        super().__init__("r12011040", [_row("TRAIN_STATUS", "2026-12-01 10:44:00.000", "late", train_id="VR 3510")])
        self.trip, self.pickups = trip, list(pickups)

    def query(self, sql):
        if "FROM passenger_trips" in sql:
            return [self.trip]
        if "FROM taxi_pickups" in sql:
            return self.pickups
        if "FROM taxi_decisions" in sql:
            return [{"booking_id": "VR-1001", "run_id": "r12011040", "decision": "BOOK NOW", "message": "locked",
                     "driver_waits_min": "5", "fare_pln": "70", "requested_at": "2026-12-01 10:44:00"}] if self.pickups else []
        if "FROM train_eta" in sql:
            return [{"train_id": "VR 3510", "run_id": "r12011040", "route": "x", "next_station": "Warszawa Centralna",
                     "predicted_delay_min": "8", "km_to_next_station": "20", "measured_at": "2026-12-01 10:44:00",
                     "predicted_arrival": "2026-12-01 11:03:00"}]
        return super().query(sql)


class FakePublisher:
    def __init__(self):
        self.sent = []

    def send(self, topic, key, row):
        self.sent.append((topic, key, row))

    def flush(self):
        pass


def _trip(leg2=None):
    return {"booking_id": "VR-1001", "run_id": "r12011040", "leg1_train": "VR 3510", "transfer_station": None,
            "leg2_train": leg2, "leg2_departure": None}


def test_taxi_order_publishes_request_with_walk_time():
    pub = FakePublisher()
    r = TestClient(create_app(TaxiLightning(_trip()), pub)).post("/api/taxi/VR-1001")
    assert r.status_code == 202
    topic, key, row = pub.sent[0]
    assert (topic, key) == ("taxi_requests", "VR-1001")
    assert row["train_id"] == "VR 3510" and row["station"] == "Warszawa Centralna" and row["walk_min"] == 6
    assert row["home_area"] and row["drive_min"] > 0 and row["delay_min"] == 8.0
    assert row["predicted_arrival"].isoformat().startswith("2026-12-01T11:03:00")


def test_taxi_refused_when_trip_continues_on_untracked_train():
    pub = FakePublisher()
    r = TestClient(create_app(TaxiLightning(_trip(leg2="VR 1402")), pub)).post("/api/taxi/VR-1001")
    assert r.status_code == 409 and pub.sent == []


def test_trip_shows_latest_taxi_pickup():
    pickups = [{"booking_id": "VR-1001", "run_id": "r12011040", "message": "old", "updated_at": "2026-12-01 10:43:00"},
               {"booking_id": "VR-1001", "run_id": "r12011040", "message": "new", "updated_at": "2026-12-01 10:44:00"}]
    body = TestClient(create_app(TaxiLightning(_trip(), pickups))).get("/api/trip/VR-1001").json()
    assert body["taxi"]["pickup"]["message"] == "new" and body["taxi_eligible"] is True
    assert body["taxi"]["decision"]["decision"] == "BOOK NOW"


def test_trip_includes_latest_journey_forecast():
    class JourneyLightning(TaxiLightning):
        def query(self, sql):
            if "FROM journey_forecast" in sql:
                return [{"booking_id": "VR-1001", "run_id": "r12011040", "headline": "Arrival in Kraków Główny 14:29 (+7 min)",
                         "waits": "VR 1402 waits 7 min for you", "route_summary": "x", "final_delay_min": "7",
                         "updated_at": "2026-12-01 10:44:00"},
                        {"booking_id": "VR-1001", "run_id": "r12011040", "headline": "older", "waits": "",
                         "route_summary": "x", "final_delay_min": "3", "updated_at": "2026-12-01 10:43:00"}]
            return super().query(sql)

    body = TestClient(create_app(JourneyLightning(_trip(leg2="VR 1402")))).get("/api/trip/VR-1001").json()
    assert body["journey"]["headline"] == "Arrival in Kraków Główny 14:29 (+7 min)"


def test_current_run_is_newest_measurement_not_largest_id():
    from app.main import _current_run

    etas = [{"run_id": "r12011040", "measured_at": "2026-12-01 11:00:00"},
            {"run_id": "r1201110113", "measured_at": "2026-12-01 11:03:00"}]
    assert _current_run(etas) == "r1201110113"


def test_trip_itinerary_lists_origin_destination_and_change():
    trip = {**_trip(leg2="VR 1402"), "transfer_station": "Warszawa Centralna"}
    body = TestClient(create_app(TaxiLightning(trip))).get("/api/trip/VR-1001").json()
    it = body["itinerary"]
    assert it["from"] == "Gdańsk Główny" and it["to"] == "Kraków Główny"
    assert [(leg["train"], leg["from"], leg["to"]) for leg in it["legs"]] == [
        ("VR 3510", "Gdańsk Główny", "Warszawa Centralna"), ("VR 1402", "Warszawa Centralna", "Kraków Główny")]


def test_passenger_list_is_served():
    people = TestClient(create_app(FakeLightning([]))).get("/api/passengers").json()
    assert any(p["booking_id"] == "VR-1244" for p in people)


def test_network_lists_recent_agent_decisions_of_current_run():
    class FeedLightning(RoutingLightning):
        def query(self, sql):
            if "FROM connection_decisions" in sql:
                return [{"run_id": "r12011120", "decision": "DEPART", "measured_at": "2026-12-01 11:22:00"},
                        {"run_id": "r12011120", "decision": "HOLD", "measured_at": "2026-12-01 11:21:00"},
                        {"run_id": "r12011040", "decision": "HOLD", "measured_at": "2026-12-01 11:00:00"}]
            if "FROM taxi_decisions" in sql:
                return [{"run_id": "r12011120", "decision": "BOOK NOW", "requested_at": "2026-12-01 11:21:30"}]
            return super().query(sql)

    body = TestClient(create_app(FeedLightning("r12011120", []))).get("/api/network").json()
    assert [d["decision"] for d in body["decisions"]] == ["DEPART", "HOLD"]
    assert body["taxi_decisions"][0]["decision"] == "BOOK NOW"
