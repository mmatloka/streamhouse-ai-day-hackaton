"""Publish the Vistula Rail scenario to Confluent Cloud.

  uv run python -m generator.produce            # one ~25-minute run
  uv run python -m generator.produce --loop     # back-to-back runs (fresh run_id each)

Publishes `connections` and `passenger_trips` once per run, then `train_positions` every 5 seconds.
Values are Avro against the schemas Flink registered for the tables in sql/01-source-tables.sql.
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from datetime import UTC, datetime

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from generator.scenario import Scenario
from tools.card import load_card

log = logging.getLogger("generator")
TICK_SEC = 5


def _avro_ready(row: dict) -> dict:
    """Datetimes → epoch millis (Flink TIMESTAMP(3) columns)."""
    return {k: int(v.timestamp() * 1000) if isinstance(v, datetime) else v for k, v in row.items()}


class Publisher:
    def __init__(self, card: dict[str, str]):
        sr = SchemaRegistryClient(
            {"url": card["F1_SCHEMA_REGISTRY_URL"], "basic.auth.user.info": f"{card['F1_SR_API_KEY']}:{card['F1_SR_API_SECRET']}"}
        )
        self.serialize = AvroSerializer(sr, None, conf={"auto.register.schemas": False, "use.latest.version": True})
        bootstrap = card["F1_KAFKA_BOOTSTRAP"].removeprefix("SASL_SSL://")
        self.producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "PLAIN",
                "sasl.username": card["F1_KAFKA_API_KEY"],
                "sasl.password": card["F1_KAFKA_API_SECRET"],
            }
        )

    def send(self, topic: str, key: str, row: dict) -> None:
        value = self.serialize(_avro_ready(row), SerializationContext(topic, MessageField.VALUE))
        self.producer.produce(topic, key=key.encode("utf-8"), value=value)
        self.producer.poll(0)

    def flush(self) -> None:
        self.producer.flush(10)


def run_once(pub: Publisher, seed: int) -> None:
    scenario = Scenario(start=datetime.now(UTC), seed=seed)
    for conn in scenario.connections():
        pub.send("connections", conn["connection_id"], conn)
    for trip in scenario.passengers():
        pub.send("passenger_trips", trip["booking_id"], trip)
    for journey in scenario.journeys():
        pub.send("journeys", journey["booking_id"], journey)
    for arrival in scenario.station_arrivals():
        pub.send("station_arrivals", arrival["train_id"], arrival)
    pub.flush()
    log.info("run %s: %d connections, %d passengers published", scenario.run_id, len(scenario.connections()), len(scenario.passengers()))
    end = scenario.start + scenario.duration()
    while (now := datetime.now(UTC)) < end:
        rows = scenario.positions(now)
        for row in rows:
            pub.send("train_positions", row["train_id"], row)
        pub.flush()
        log.info(" | ".join(f"{r['train_id']} {r['km_to_next_station']:5.1f} km @ {r['speed_kph']:5.1f}" for r in rows))
        time.sleep(TICK_SEC)


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--creds")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--loop", action="store_true")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", stream=sys.stdout)
    pub = Publisher(load_card(args.creds))
    while True:
        run_once(pub, args.seed)
        if not args.loop:
            break
        time.sleep(30)


if __name__ == "__main__":
    main()
