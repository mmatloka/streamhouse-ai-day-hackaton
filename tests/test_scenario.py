from datetime import UTC, datetime, timedelta

from generator.scenario import Scenario

T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def _pos(s, train, minutes):
    return next(p for p in s.positions(T0 + timedelta(minutes=minutes)) if p["train_id"] == train)


def _predicted_delay_min(p):
    eta = p["event_time"] + timedelta(hours=p["km_to_next_station"] / p["speed_kph"])
    return (eta - p["scheduled_arrival_next"]).total_seconds() / 60


def test_feeder_delay_grows():
    s = Scenario(start=T0, seed=7)
    first = _pos(s, "VR 3510", 0)
    assert 38 <= first["km_to_next_station"] <= 40
    assert first["speed_kph"] > 150
    later = _pos(s, "VR 3510", 4)
    assert later["speed_kph"] < 110
    assert _predicted_delay_min(later) >= 7


def test_on_time_train_has_no_delay():
    s = Scenario(start=T0, seed=7)
    assert abs(_predicted_delay_min(_pos(s, "VR 2210", 4))) < 2


def test_connection_counts_match_passengers():
    s = Scenario(start=T0, seed=7)
    conn = next(c for c in s.connections() if c["feeder_train"] == "VR 3510")
    transfer = [p for p in s.passengers() if p["leg1_train"] == "VR 3510" and p["leg2_train"] == "VR 1402"]
    onboard = [p for p in s.passengers() if p["leg1_train"] == "VR 1402"]
    assert conn["transfer_passengers"] == len(transfer) > 0
    assert conn["onboard_passengers"] == len(onboard) > 0
    assert conn["onboard_tight_onward"] == sum(1 for p in onboard if p["leg2_train"] == "VR 6120")


def test_records_carry_run_id_and_train_arrives():
    s = Scenario(start=T0, seed=7)
    assert all(r["run_id"] == s.run_id for r in s.connections() + s.passengers())
    # after ~25 min the feeder has arrived and stops reporting
    assert not [p for p in s.positions(T0 + timedelta(minutes=40)) if p["train_id"] == "VR 3510"]
