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

About 20 minutes end to end. Commands work in macOS/Linux shells and Windows PowerShell (Windows variants noted).

### 0. Prerequisites

- A [Confluent Cloud](https://confluent.cloud) account **with a payment method** (Billing & payment → Payment details →
  Add credit card; new accounts get free credit). Without one, creating the cluster fails with `402 Payment Required`.
- `git`, [`uv`](https://docs.astral.sh/uv/), `terraform`, and the Confluent CLI. Install steps for Mac and Windows:
  [quickstart-streamhouse prerequisites](https://github.com/confluentinc/quickstart-streamhouse#prerequisites).

### 1. Base infrastructure (Confluent's quickstart, ~10 minutes)

Creates the environment, Kafka cluster, Schema Registry, Flink compute pool, API keys, and the hosted Claude model
`llm_textgen_model`.

```bash
git clone https://github.com/confluentinc/quickstart-streamhouse.git
cd quickstart-streamhouse
confluent login                                  # opens the browser if you sign in with SSO
uv run deploy --lab agentic-pit-decisions
```

Deploy asks:
- **Email (Enter to skip)**: press Enter if `confluent login` succeeded, otherwise type your email and password.
- **Deploy into an existing environment?**: press Enter for a new one.
- **Ready to deploy …? (y/n)**: `y`.

At the end it prints your **catalog** (environment) and **database** (cluster) names and writes a credential card
to `tmp/agentic-pit-decisions-card.env`. If it stops with a network error, run the same command again: it continues
where it left off.

It also creates three F1 demo tables this project doesn't use. For a clean Stream Lineage, drop them in the Console's
Flink SQL workspace (catalog and database as printed):

```sql
DROP TABLE `car_telemetry`; DROP TABLE `race_standings`; DROP TABLE `driver_race_history`;
```

### 2. This repo

```bash
cd ..
git clone https://github.com/mmatloka/streamhouse-ai-day-hackaton.git
cd streamhouse-ai-day-hackaton
cp ../quickstart-streamhouse/tmp/agentic-pit-decisions-card.env card.env
# Windows PowerShell: copy ..\quickstart-streamhouse\tmp\agentic-pit-decisions-card.env card.env
uv sync
```

`card.env` holds API keys: it is gitignored, never commit it.

### 3. Source tables, data, and the Flink pipeline

```bash
uv run python -m tools.run_sql sql/00-model.sql sql/01-source-tables.sql
```

In a **second terminal** (same folder), start the generator and leave it running. Each run is ~50 minutes of
real-time traffic and then starts over:

```bash
uv run python -m generator.produce --loop
```

Back in the first terminal, start the pipeline and the two agents:

```bash
uv run python -m tools.run_sql sql/02-train-eta.sql sql/03-connection-risk.sql sql/04-agent.sql sql/05-connection-decisions.sql sql/06-passenger-updates.sql sql/07-taxi.sql sql/08-journey-forecast.sql
```

Every statement should print `✓ … RUNNING` or `✓ … COMPLETED`. Rerunning is safe; a statement that failed earlier
is reported, and `--replace` resubmits it.

### 4. Enable Lightning Tables

Only now: the output topics exist once the step 3 jobs are running. The app reads these seven topics through
Lightning: `passenger_updates`, `train_eta`, `connection_decisions`, `passenger_trips`, `journey_forecast`,
`taxi_decisions`, `taxi_pickups`.

**Console** (recommended):

1. Open [confluent.cloud](https://confluent.cloud) → **Environments** → your environment (the catalog name from
   step 1, e.g. `streamhouse-xxxxxxxx-env`) → your cluster (`streamhouse-xxxxxxxx-cluster`) → **Topics**.
2. In the **Lightning Tables** column, click **+ Enable** next to each of the seven topics, then **Enable** in the
   dialog.
3. Wait a minute or two until the dialog says **Lightning Table is enabled**, then **Done**.

**Or from the CLI** (your signed-in user; an API key isn't allowed to do this):

```bash
confluent login
uv run python -m tools.enable_lightning
```

### 5. Open the Journey Tracker

```bash
uv run python -m app.main
```

Open <http://localhost:8002> and pick a passenger. Flink commits to Lightning once a minute, so allow about
2 minutes after starting the generator for the first predictions and about 3 for the agents' first decisions.
Sections whose topic has no Lightning yet simply stay hidden.

Passengers worth following (one per scenario, listed on the page):

| Booking | Journey | What happens |
|---|---|---|
| `VR-1244` | Olsztyn → Lublin, change at Warszawa | VR 6305 breaks down (~27 min late); VR 1680 can't wait; the agent routes the passenger via IC 3520 (+35 min) |
| `VR-1001` | Gdańsk → Kraków, change at Warszawa | VR 3510 ~8 min late; the agent holds VR 1402 for 7 min |
| `VR-1079` | Warszawa → Zakopane, change at Kraków | Knock-on: VR 1402 leaves 7 min late, the change to VR 6120 is still safe |
| `VR-1296` | Warszawa → Lublin on VR 1680 | Departs on time: the agent didn't hold it for the broken-down train |
| `VR-1039` | Gdańsk → Warszawa, then taxi home | Order a taxi: the taxi agent books before the surge; pickup follows the train |
| `VR-1169` | Szczecin → Wrocław, change at Poznań | Everything on time, no decision needed |

### Optional: ask an AI assistant over MCP

In the quickstart checkout, `uv run setup-rtce` registers the Real-Time Context Engine with Claude Code. Then ask,
for example, *"Which passengers on VR 1402 need to know about a late departure?"*

### Tear down

Stop the generator and the app (Ctrl+C), then in the quickstart checkout run `uv run destroy` and answer `y`.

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
