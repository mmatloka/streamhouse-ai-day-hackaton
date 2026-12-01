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
    # Technical failure two minutes in: pantograph damage, continues at reduced speed (~27 min late).
    Train("VR 6305", "Olsztyn Główny → Warszawa Centralna", "Warszawa Centralna", 50, 150, ((0, 150), (2, 60))),
    Train("VR 2840", "Kraków Płaszów → Katowice", "Katowice", 35, 140, ((0, 140),)),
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
        lub_dep = self._arrival("VR 6305") + timedelta(minutes=7)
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
            {
                "connection_id": f"WAW-6305-1680-{self.run_id}",
                "station": "Warszawa Centralna",
                "feeder_train": "VR 6305",
                "connecting_train": "VR 1680",
                "connecting_route": "Warszawa Centralna → Lublin Główny",
                "scheduled_departure": lub_dep,
                "platform": "6",
                "min_transfer_min": 4,
                "onward_slack_min": 6,
                "onward_train": "VR 1690",
                # Two ways home for missed transfers; the agent picks the fastest
                "next_alternative_train": "IC 3520 via Dęblin (1 change, reaches Lublin Główny 35 min later than planned)"
                " or VR 1684 direct (reaches Lublin Główny 60 min later than planned)",
                "next_alternative_departure": lub_dep + timedelta(minutes=22),
            },
        ]

    def _build_passengers(self) -> list[dict]:
        waw, poz, lub = self._connection_defs()
        lublin_arr = lub["scheduled_departure"] + timedelta(hours=2, minutes=5)
        krakow_arr = waw["scheduled_departure"] + timedelta(hours=2, minutes=20)
        krakow_onward = krakow_arr + timedelta(minutes=12)
        zakopane_arr = krakow_onward + timedelta(hours=2, minutes=40)
        wroclaw_arr = poz["scheduled_departure"] + timedelta(hours=2, minutes=10)
        waw_id, poz_id, lub_id = waw["connection_id"], poz["connection_id"], lub["connection_id"]
        # (count, leg1, change station, leg2, leg2 departure,
        #  role, route summary, final destination, final train, scheduled final arrival, connection, alternative delay)
        groups = [
            (38, "VR 3510", "Warszawa Centralna", "VR 1402", waw["scheduled_departure"], "TRANSFER",
             "VR 3510 to Warszawa Centralna · change · VR 1402 to Kraków Główny", "Kraków Główny", "VR 1402", krakow_arr, waw_id, 60),
            (40, "VR 3510", None, None, None, "SINGLE",
             "VR 3510 to Warszawa Centralna", "Warszawa Centralna", "VR 3510", self._arrival("VR 3510"), None, 0),
            (18, "VR 1402", "Kraków Główny", "VR 6120", krakow_onward, "ONBOARD_ONWARD",
             "VR 1402 to Kraków Główny · change · VR 6120 to Zakopane", "Zakopane", "VR 6120", zakopane_arr, waw_id, 120),
            (72, "VR 1402", None, None, None, "ONBOARD",
             "VR 1402 to Kraków Główny", "Kraków Główny", "VR 1402", krakow_arr, waw_id, 0),
            (25, "VR 2210", "Poznań Główny", "VR 4417", poz["scheduled_departure"], "TRANSFER",
             "VR 2210 to Poznań Główny · change · VR 4417 to Wrocław Główny", "Wrocław Główny", "VR 4417", wroclaw_arr, poz_id, 45),
            (30, "VR 2210", None, None, None, "SINGLE",
             "VR 2210 to Poznań Główny", "Poznań Główny", "VR 2210", self._arrival("VR 2210"), None, 0),
            (20, "VR 5730", None, None, None, "SINGLE",
             "VR 5730 to Katowice", "Katowice", "VR 5730", self._arrival("VR 5730"), None, 0),
            (22, "VR 6305", "Warszawa Centralna", "VR 1680", lub["scheduled_departure"], "TRANSFER",
             "VR 6305 to Warszawa Centralna · change · VR 1680 to Lublin Główny", "Lublin Główny", "VR 1680", lublin_arr, lub_id, 35),
            (30, "VR 6305", None, None, None, "SINGLE",
             "VR 6305 to Warszawa Centralna", "Warszawa Centralna", "VR 6305", self._arrival("VR 6305"), None, 0),
            (60, "VR 1680", None, None, None, "ONBOARD",
             "VR 1680 to Lublin Główny", "Lublin Główny", "VR 1680", lublin_arr, lub_id, 0),
            (25, "VR 2840", None, None, None, "SINGLE",
             "VR 2840 to Katowice", "Katowice", "VR 2840", self._arrival("VR 2840"), None, 0),
        ]
        conns = {c["connection_id"]: c for c in (waw, poz, lub)}
        passengers, self._journeys, n = [], [], 1001
        for count, leg1, station, leg2, dep, role, summary, final, final_train, final_arr, conn_id, alt in groups:
            for _ in range(count):
                booking = f"VR-{n}"
                passengers.append(
                    {
                        "booking_id": booking,
                        "passenger_name": f"{self._rng.choice(FIRST_NAMES)} {self._rng.choice(LAST_NAMES)}",
                        "leg1_train": leg1,
                        "transfer_station": station,
                        "leg2_train": leg2,
                        "leg2_departure": dep,
                        "run_id": self.run_id,
                    }
                )
                conn = conns.get(conn_id)
                self._journeys.append(
                    {
                        "booking_id": booking,
                        "run_id": self.run_id,
                        "role": role,
                        "route_summary": summary,
                        "current_train": leg1,
                        "final_destination": final,
                        "final_train": final_train,
                        "scheduled_final_arrival": final_arr,
                        "connection_id": conn_id,
                        "change_station": station,
                        "transfer_buffer_min": {waw_id: 6 - 4, poz_id: 8 - 5, lub_id: 7 - 4}[conn_id] if role == "TRANSFER" else None,
                        "onward_train": conn["onward_train"] if role == "ONBOARD_ONWARD" else None,
                        "onward_slack_min": conn["onward_slack_min"] if role == "ONBOARD_ONWARD" else None,
                        "alternative_delay_min": alt,
                    }
                )
                n += 1
        return passengers

    def station_arrivals(self) -> list[dict]:
        """Taxi-market context per arriving train: who gets off, and who else lands at the station at the same time."""
        alighting = {"VR 3510": 78, "VR 2210": 55, "VR 5730": 20, "VR 6305": 52, "VR 2840": 25}
        other = {"VR 3510": ("EC 41 from Berlin", 380), "VR 2210": ("none", 0), "VR 5730": ("VR 2840 from Kraków", 25),
                 "VR 6305": ("none", 0), "VR 2840": ("VR 5730 from Wrocław", 20)}
        return [
            {
                "train_id": t.train_id,
                "station": t.next_station,
                "alighting_passengers": alighting[t.train_id],
                "other_train": other[t.train_id][0],
                "other_train_passengers": other[t.train_id][1],
                "scheduled_arrival": self._arrival(t.train_id),
                "run_id": self.run_id,
            }
            for t in TRAINS
        ]

    def journeys(self) -> list[dict]:
        """Each booking's whole route, final destination and timetabled final arrival."""
        return list(self._journeys)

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
