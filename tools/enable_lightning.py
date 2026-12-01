"""Enable Lightning Tables (and so the Real-Time Context Engine) on the app's output topics.

  confluent login                      # once; enabling a topic needs your user, not an API key
  uv run python -m tools.enable_lightning

Or click "+ Enable" in the Lightning Tables column of the Console's Topics page for the same seven topics.
"""

import shutil
import subprocess
import sys

from tools.card import load_card

TOPICS = {
    "passenger_updates": "Live trip status per passenger booking: train estimate, connection decision, knock-on",
    "train_eta": "Position-based predicted arrival and delay per train, every minute",
    "connection_decisions": "Connection hold agent decisions (HOLD or DEPART) with passenger messages",
    "passenger_trips": "Booked itineraries: first leg, change station, second leg",
    "taxi_pickups": "Taxi pickup time per booking, following the train's live predicted arrival",
    "taxi_decisions": "Taxi agent decisions: when to book (surge), driver waiting time, fare, home ETA",
    "journey_forecast": "Predicted arrival at each booking's final destination and every wait on the route",
}


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    c = load_card(sys.argv[1] if len(sys.argv) > 1 else None)
    confluent = shutil.which("confluent") or sys.exit("Install the Confluent CLI and run `confluent login` first.")
    for topic, description in TOPICS.items():
        r = subprocess.run(
            [confluent, "rtce", "rtce-topic", "create", "--cloud", "aws", "--region", c["F1_REGION"],
             "--topic-name", topic, "--description", description,
             "--cluster", c["F1_CLUSTER_ID"], "--environment", c["F1_ENVIRONMENT_ID"]],
            capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=120,
        )
        err = r.stderr.strip()
        ok = r.returncode == 0 or "already exists" in err.lower()
        print(f"{'✓' if ok else '✗'} {topic}{'' if ok else ': ' + err[:300]}")


if __name__ == "__main__":
    main()
