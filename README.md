# Train Connection Guardian

Live, position-based train delay prediction and AI connection decisions for passengers on multi-train
trips — built on a Confluent Cloud **Streamhouse** with **Streaming Agents** and **Lightning Tables**.

*Streamhouse AI Day hackathon entry. All data is synthetic; "Vistula Rail" is a fictional operator.*

## What it does

A passenger changing trains should never act on stale information.

1. **Predicts delays from where the train is, not from the timetable.** Every train reports its position
   every 5 seconds. Flink turns *distance left ÷ current speed* into a predicted arrival every minute.
   Fast trains run 100+ km between stops, so this spots a delay ~20 minutes before the train would
   miss a timetable point.
2. **Decides whether the connecting train waits.** When a predicted delay breaks a transfer, a
   **streaming agent** (Claude hosted in Confluent, `AI_RUN_AGENT`) decides **HOLD n min** or **DEPART**,
   weighing the transferring passengers against everyone on the connecting train and *their* onward
   connections, and writes what each group is told. It re-decides every minute as the prediction moves.
3. **Tells everyone affected, including the knock-on.** Flink fans the decision out to every booking:
   transfer passengers learn their train waits (or which train to take instead), passengers already on
   the connecting train learn why it leaves late. Served per booking from **Lightning Tables** to the
   *My trip* page, and to any AI assistant over the Real-Time Context Engine (MCP).

4. **The whole journey, not just the next train.** `journey_forecast` propagates the prediction and the
   agent's decisions down each booking's route: predicted arrival at the *final* destination, and every
   wait on the way ("VR 1402 waits 7 min at Warszawa; VR 6120 does not need to wait, you keep 5 min to
   change at Kraków").
5. **Door to door, surge-aware.** A passenger whose journey ends on a tracked train can order a taxi from
   *My trip*. A second streaming agent (`taxi_agent`) decides **when** to book: a full train plus another
   train arriving at the same time means surge pricing, so it books early to lock the normal price, and sets
   how long the driver waits for free if the train slips. The pickup and the ETA home then follow the
   train's live predicted arrival plus the walk to the rank, updated by Flink every minute.

## Screenshots

**A breakdown and a missed connection.** VR 6305 has a technical failure (~27 min late). The connection agent lets
VR 1680 to Lublin leave on time and routes the passenger via the fastest alternative; the page shows the new arrival
at the final destination, the live network map, and both agents' decisions with their reasoning.

![Journey Tracker: VR-1244, breakdown, rerouting, live map and agent decisions](docs/images/journey-tracker-breakdown.png)

**Knock-on, explained.** VR 1402 waits 7 minutes for a late feeder; its passengers learn it before leaving home, and
that their own change in Kraków is still safe.

![Journey Tracker: VR-1079, held departure and safe onward change](docs/images/journey-tracker-knock-on.png)

**Door to door, surge-aware.** The taxi agent books before two trains flood the rank (2× surge), and the pickup and
home time follow the train's live position.

![Journey Tracker: VR-1039, surge-aware taxi following the train](docs/images/journey-tracker-taxi.png)

## Architecture

```
generator (Python, Avro)                 Flink SQL (Confluent Cloud)
 ├─ train_positions  every 5 s ──► train_eta            1-min TUMBLE: km left / avg speed → predicted delay
 ├─ connections      per run   ─┐        │
 └─ passenger_trips  per run   ─┼──► connection_risk     train_eta ⋈ connections, transfer no longer fits
                                │        │
                                │   connection_decisions AI_RUN_AGENT(connection_hold_agent) → HOLD/DEPART + messages
                                │        │
                                └──► passenger_updates   fan-out per booking: train status, connection, knock-on
 journeys (booking system) ─────────► journey_forecast    journeys ⋈ train_eta / connection_decisions → final arrival
 My trip page ─ taxi_requests ─┬────► taxi_decisions      AI_RUN_AGENT(taxi_agent) ⋈ station_arrivals: surge-aware booking
 station_arrivals ──────────────┘ └──► taxi_pickups        taxi_requests ⋈ train_eta: pickup + ETA home follow the train
                                         │
                       Lightning Tables (passenger_updates, train_eta, connection_decisions)
                         ├─ My trip page (FastAPI, Lightning Query API)
                         └─ RTCE MCP → Claude Code / any agent
```

| File | What |
|---|---|
| `generator/scenario.py` | Seeded scenario, 9 trains, 380 passengers: VR 3510 hits a speed restriction (~8 min late) → the agent holds VR 1402 at Warszawa; VR 1402 carries passengers with a 12-min onward change at Kraków; VR 6305 has a technical failure (~27 min late) → VR 1680 to Lublin can't wait, transfer passengers are routed via the fastest alternative; VR 2210 → VR 4417 at Poznań runs on time; VR 5730 and VR 2840 arrive at Katowice together |
| `generator/produce.py` | Publishes the scenario (Avro via Schema Registry), `--loop` for back-to-back runs |
| `sql/01-source-tables.sql` | `train_positions`, `connections`, `passenger_trips` |
| `sql/02-train-eta.sql` | Position-based predicted arrival per train |
| `sql/03-connection-risk.sql` | Connections whose transfer no longer fits |
| `sql/04-agent.sql` | `connection_hold_agent` (CREATE AGENT on hosted Claude) |
| `sql/05-connection-decisions.sql` | `AI_RUN_AGENT` streaming agent → parsed decision + messages |
| `sql/06-passenger-updates.sql` | Per-booking fan-out (train status, connection, departure change) |
| `sql/00-model.sql` | `llm_textgen_model`: Claude hosted in Confluent |
| `sql/08-journey-forecast.sql` | `journeys` and `journey_forecast`: final arrival and waits per booking |
| `sql/07-taxi.sql` | `station_arrivals`, `taxi_requests`, `taxi_agent`, `taxi_decisions`, `taxi_pickups` |
| `app/` | *My trip* page over the Lightning Query API; publishes taxi requests to Kafka |
| `tools/` | Flink SQL runner, Lightning enabler, credential card loader |

## Setup

Prerequisites: a Confluent Cloud account with a payment method, plus `git`, `uv`, `terraform`, and the
Confluent CLI (install steps: [quickstart-streamhouse README](https://github.com/confluentinc/quickstart-streamhouse#prerequisites)).

1. **Base infrastructure** (environment, Kafka cluster, Flink pool, keys, and the hosted Claude model
   `llm_textgen_model`) from Confluent's quickstart, ~10 minutes:

   ```bash
   git clone https://github.com/confluentinc/quickstart-streamhouse.git
   cd quickstart-streamhouse
   uv run deploy --lab agentic-pit-decisions
   ```

   It writes a credential card to `tmp/agentic-pit-decisions-card.env`. It also creates three F1 demo
   tables (`car_telemetry`, `race_standings`, `driver_race_history`) that this project doesn't use;
   drop them in the SQL workspace if you want a clean Stream Lineage.

2. **This repo**: copy that card in as `card.env` (gitignored) and install:

   ```bash
   cd ..
   git clone https://github.com/mmatloka/streamhouse-ai-day-hackaton.git
   cd streamhouse-ai-day-hackaton
   cp ../quickstart-streamhouse/tmp/agentic-pit-decisions-card.env card.env   # Windows: copy ..\quickstart-streamhouse\tmp\agentic-pit-decisions-card.env card.env
   uv sync
   ```

3. **Source tables, then data, then the pipeline:**

   ```bash
   uv run python -m tools.run_sql sql/00-model.sql sql/01-source-tables.sql
   uv run python -m generator.produce --loop          # leave running (new terminal for the rest)
   uv run python -m tools.run_sql sql/02-train-eta.sql sql/03-connection-risk.sql sql/04-agent.sql sql/05-connection-decisions.sql sql/06-passenger-updates.sql sql/07-taxi.sql sql/08-journey-forecast.sql
   ```

4. **Lightning Tables** on the outputs (needs your signed-in user):

   ```bash
   confluent login
   uv run python -m tools.enable_lightning
   ```

   Or in the Console: **Topics** → **+ Enable** in the Lightning Tables column for `passenger_updates`,
   `train_eta`, `connection_decisions`, `passenger_trips`, `taxi_decisions`, `taxi_pickups`, and `journey_forecast`.

5. **Journey Tracker page**: `uv run python -m app.main` → <http://localhost:8002>. It tracks the
   door-to-door journey of any of the 380 synthetic passengers; the page lists one per kind of journey, e.g.
   `VR-1244` (Olsztyn → Lublin: VR 6305 breaks down, the agent lets VR 1680 go and routes the passenger via
   the fastest alternative, IC 3520 via Dęblin, with the new arrival time). Also:
   `VR-1001` (changes VR 3510 → VR 1402 at Warszawa), `VR-1079` (on VR 1402, onward to Zakopane),
   `VR-1039` (ends in Warszawa: order a taxi that follows the train's live arrival),
   `VR-1169` (on-time change at Poznań), `VR-1224` (VR 5730, slightly late).

Optional — ask an AI assistant about live trips over MCP: in the quickstart checkout run
`uv run setup-rtce`, then ask Claude Code *"Which passengers on VR 1402 need to know about a late departure?"*

Tear down: `uv run destroy` in the quickstart checkout.

## Schemas

Source tables (Avro, registered by Flink from `sql/01-source-tables.sql`):

```sql
train_positions (train_id STRING, route STRING, next_station STRING, km_to_next_station DOUBLE,
                 speed_kph DOUBLE, scheduled_arrival_next TIMESTAMP(3), run_id STRING,
                 event_time TIMESTAMP(3), WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND)
connections     (connection_id, station, feeder_train, connecting_train, connecting_route STRING,
                 scheduled_departure TIMESTAMP(3), platform STRING, min_transfer_min INT, onward_slack_min INT,
                 onward_train STRING, next_alternative_train STRING, next_alternative_departure TIMESTAMP(3),
                 transfer_passengers INT, onboard_passengers INT, onboard_tight_onward INT, run_id STRING)
passenger_trips (booking_id, passenger_name, leg1_train, transfer_station, leg2_train STRING,
                 leg2_departure TIMESTAMP(3), run_id STRING)
```

Served table `passenger_updates`: `booking_id, passenger_name, run_id, train_id, kind
(TRAIN_STATUS | CONNECTION | DEPARTURE_CHANGE), message, delay_min, decision, updated_at`.

## Notes

- `AI_RUN_AGENT` needs append-only input, so every pipeline table is append-only and connection load
  counts arrive as a booking-system snapshot from the generator.
- Lightning returns every version of a row; the page reads the newest per booking and kind, from the
  latest generator run (`run_id`).
- Times are generated in UTC and shown in Polish local time (UTC+1 in winter).
