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
