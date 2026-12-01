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
