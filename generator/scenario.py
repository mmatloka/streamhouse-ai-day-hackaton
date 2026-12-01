"""Synthetic Vistula Rail scenario: trains approaching hubs, connections, and multi-leg passenger trips.

Real-time, ~25 minutes per run. VR 3510 hits a temporary speed restriction one minute in, so its
position-based arrival prediction drifts ~8 minutes late and puts the VR 1402 connection at risk.
VR 2210 runs on time (the "no risk" path); VR 5730 runs a little late with no connection at stake.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta

FIRST_NAMES = [
    "Anna", "Piotr", "Katarzyna", "Tomasz", "Magdalena", "Michał", "Agnieszka", "Paweł", "Joanna", "Krzysztof",
    "Ewa", "Marcin", "Zofia", "Jakub", "Aleksandra", "Wojciech", "Natalia", "Kamil", "Julia", "Bartosz",
]
LAST_NAMES = [
    "Nowak", "Kowalska", "Wiśniewski", "Wójcik", "Kamińska", "Lewandowski", "Zielińska", "Szymański",
    "Woźniak", "Dąbrowska", "Kozłowski", "Jankowska", "Mazur", "Krawczyk", "Piotrowska", "Grabowski",
]


@dataclass(frozen=True)
class Train:
    train_id: str
    route: str
    next_station: str
    start_km: float
    nominal_kph: float
    # (from_minute, speed_kph) segments of the actual run
    profile: tuple[tuple[float, float], ...]

    @property
    def scheduled_minutes(self) -> float:
        return self.start_km / self.nominal_kph * 60

    def km_travelled(self, minutes: float) -> float:
        km = 0.0
        for i, (start, speed) in enumerate(self.profile):
            end = self.profile[i + 1][0] if i + 1 < len(self.profile) else float("inf")
            if minutes <= start:
                break
            km += speed * (min(minutes, end) - start) / 60
        return km

    def speed_at(self, minutes: float) -> float:
        return [speed for start, speed in self.profile if start <= minutes][-1]


TRAINS = (
    Train("VR 3510", "Gdańsk Główny → Warszawa Centralna", "Warszawa Centralna", 40, 160, ((0, 160), (1, 100))),
    Train("VR 2210", "Szczecin Główny → Poznań Główny", "Poznań Główny", 30, 150, ((0, 150),)),
    Train("VR 5730", "Wrocław Główny → Katowice", "Katowice", 45, 140, ((0, 140), (2, 125))),
)


@dataclass
class Scenario:
    start: datetime
    seed: int = 7
    run_id: str = ""
    _rng: random.Random = field(init=False, repr=False)

    def __post_init__(self) -> None:
        self.run_id = self.run_id or self.start.strftime("r%m%d%H%M%S")
        self._rng = random.Random(self.seed)
        self._passengers = self._build_passengers()

    def _arrival(self, train_id: str) -> datetime:
        train = next(t for t in TRAINS if t.train_id == train_id)
        return self.start + timedelta(minutes=train.scheduled_minutes)

    def _connection_defs(self) -> list[dict]:
        waw_dep = self._arrival("VR 3510") + timedelta(minutes=6)
        poz_dep = self._arrival("VR 2210") + timedelta(minutes=8)
        return [
            {
                "connection_id": f"WAW-3510-1402-{self.run_id}",
                "station": "Warszawa Centralna",
                "feeder_train": "VR 3510",
                "connecting_train": "VR 1402",
                "connecting_route": "Warszawa Centralna → Kraków Główny",
                "scheduled_departure": waw_dep,
                "platform": "4",
                "min_transfer_min": 4,
                "onward_slack_min": 12,
                "onward_train": "VR 6120",
                "next_alternative_train": "VR 1406",
                "next_alternative_departure": waw_dep + timedelta(minutes=60),
            },
            {
                "connection_id": f"POZ-2210-4417-{self.run_id}",
                "station": "Poznań Główny",
                "feeder_train": "VR 2210",
                "connecting_train": "VR 4417",
                "connecting_route": "Poznań Główny → Wrocław Główny",
                "scheduled_departure": poz_dep,
                "platform": "2",
                "min_transfer_min": 5,
                "onward_slack_min": 30,
                "onward_train": "VR 4790",
                "next_alternative_train": "VR 4421",
                "next_alternative_departure": poz_dep + timedelta(minutes=45),
            },
        ]

    def _build_passengers(self) -> list[dict]:
        waw, poz = self._connection_defs()
        krakow_onward = waw["scheduled_departure"] + timedelta(hours=2, minutes=20 + 12)
        groups = [
            (38, "VR 3510", "Warszawa Centralna", "VR 1402", waw["scheduled_departure"]),
            (40, "VR 3510", None, None, None),
            (18, "VR 1402", "Kraków Główny", "VR 6120", krakow_onward),
            (72, "VR 1402", None, None, None),
            (25, "VR 2210", "Poznań Główny", "VR 4417", poz["scheduled_departure"]),
            (30, "VR 2210", None, None, None),
            (20, "VR 5730", None, None, None),
        ]
        passengers, n = [], 1001
        for count, leg1, station, leg2, dep in groups:
            for _ in range(count):
                passengers.append(
                    {
                        "booking_id": f"VR-{n}",
                        "passenger_name": f"{self._rng.choice(FIRST_NAMES)} {self._rng.choice(LAST_NAMES)}",
                        "leg1_train": leg1,
                        "transfer_station": station,
                        "leg2_train": leg2,
                        "leg2_departure": dep,
                        "run_id": self.run_id,
                    }
                )
                n += 1
        return passengers

    def passengers(self) -> list[dict]:
        return list(self._passengers)

    def connections(self) -> list[dict]:
        rows = []
        for conn in self._connection_defs():
            transfer = [
                p for p in self._passengers
                if p["leg1_train"] == conn["feeder_train"] and p["leg2_train"] == conn["connecting_train"]
            ]
            onboard = [p for p in self._passengers if p["leg1_train"] == conn["connecting_train"]]
            tight = [p for p in onboard if p["leg2_train"] == conn["onward_train"]]
            rows.append(
                {
                    **conn,
                    "transfer_passengers": len(transfer),
                    "onboard_passengers": len(onboard),
                    "onboard_tight_onward": len(tight),
                    "run_id": self.run_id,
                }
            )
        return rows

    def positions(self, now: datetime) -> list[dict]:
        minutes = (now - self.start).total_seconds() / 60
        rows = []
        for train in TRAINS:
            remaining = train.start_km - train.km_travelled(minutes)
            if remaining <= 0.05:
                continue  # arrived: stops reporting
            rows.append(
                {
                    "train_id": train.train_id,
                    "route": train.route,
                    "next_station": train.next_station,
                    "km_to_next_station": round(remaining, 2),
                    "speed_kph": round(train.speed_at(minutes) + self._rng.uniform(-2, 2), 1),
                    "scheduled_arrival_next": self._arrival(train.train_id),
                    "run_id": self.run_id,
                    "event_time": now,
                }
            )
        return rows

    def duration(self) -> timedelta:
        return timedelta(minutes=max(t.start_km / min(s for _, s in t.profile) * 60 for t in TRAINS) + 1)
