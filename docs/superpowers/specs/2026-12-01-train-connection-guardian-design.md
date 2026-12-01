# Train Connection Guardian — design

Hackathon: Streamhouse AI Day, "Confluent Intelligence AI App" (must use Streaming Agents and/or Lightning Tables).
Deadline 2026-12-01 12:30 GMT. Built on the deployed environment from `quickstart-streamhouse` (`uv run deploy --lab agentic-pit-decisions`), reusing its hosted Claude model `llm_textgen_model`.

## Intent

A passenger on a multi-train trip should never act on stale delay information. Today they learn about a delay
when the station board updates, and about a missed connection when they are already on the platform.
Goal: lower passenger stress by telling them early, and telling them what to do.

## What the passenger gets

1. **Predicted delay, from the train's live position.** Each train reports its position every 5 s:
   km left to the next station and current speed. Fast trains run 100+ km between stops, so position
   (not timetable checkpoints) is what reveals a delay early. Flink computes the predicted arrival
   and delay continuously.
2. **A connection answer.** When a predicted delay puts a transfer at risk, a streaming agent decides whether
   the connecting train **HOLDs** (and for how long) or **DEPARTs**, weighing transferring passengers against
   the passengers already on the connecting train and their own onward connections.
   Transfer passengers get "your train waits N min, platform X" or "it won't wait, take the next one at HH:MM".
3. **Knock-on transparency.** Passengers on a held train are told why it departs late and whether their own
   onward connection is still safe.

Non-goals: real operator data, ticketing, rebooking transactions, conductor app (stretch only).
Anti-goal: an AI that only rephrases a rule — the hold/depart decision must be the agent's.

## Approaches considered

- **A (chosen):** Flink predicts delays and finds at-risk connections; a streaming agent decides HOLD/DEPART
  and writes one message per affected group; Flink fans those out per passenger; Lightning Tables serve status.
  One model call per at-risk connection per minute.
- B: the agent writes every passenger's message — one model call per passenger, too slow and costly live.
- C: rule-based hold decision, agent only phrases messages — AI is decoration.

## Data (all synthetic, fictional operator "Vistula Rail")

Produced by a Python generator (Avro via Schema Registry), seeded and with a controllable start time.

| Topic | Mode | Fields |
|---|---|---|
| `train_positions` | append | train_id, route, next_station, km_to_next_station, speed_kph, scheduled_arrival_next (TIMESTAMP), event_time |
| `connections` | append (published once per run) | connection_id, station, feeder_train, connecting_train, scheduled_departure, platform, min_transfer_min, transfer_passengers, onboard_passengers, onboard_tight_onward (passengers on the connecting train whose own onward slack < 15 min), onward_slack_min, next_alternative_train, next_alternative_departure |
| `passenger_trips` | append (published once per run) | booking_id, passenger_name, leg1_train, transfer_station, leg2_train, leg2_departure |

Connection load counts are precomputed by the generator from the generated passengers (a booking-system
snapshot); a shortcut that keeps the agent's input append-only.

Scenario (real time, ~15 min, loops): feeder **VR 3510** (Gdańsk → Warszawa Centralna) is 40 km out, due in
~15 min, connects at Warszawa Centralna to **VR 1402** (→ Kraków Główny, departs 6 min after VR 3510's
scheduled arrival). A signal fault slows VR 3510 to ~50 km/h, so the predicted delay grows to ~10 min.
VR 1402 carries passengers with a tight onward connection at Kraków to **VR 6120** (→ Zakopane), so holding
too long breaks theirs. A second, on-time train pair shows the "no risk" path.

## Flink pipeline

1. `train_eta` (append): 1-minute TUMBLE per train over `train_positions`; last km_to_next, avg speed →
   `predicted_arrival = window_end + km_to_next / avg_speed`, `predicted_delay_min` vs `scheduled_arrival_next`.
2. `connection_risk` (append): `train_eta` ⋈ `connections` on feeder_train = train_id and station = next_station
   (inner join of two append streams stays append). `at_risk` when predicted arrival + min transfer >
   scheduled departure. Only at-risk rows go to the agent.
3. `connection_hold_agent` (CREATE AGENT on `llm_textgen_model`) + `connection_decisions` (append, AI_RUN_AGENT):
   labeled-line output — Decision (HOLD | DEPART), Hold Minutes, Transfer Message, Onboard Message, Reasoning —
   parsed with REGEXP_EXTRACT (same pattern as `pit_decisions`).
4. `passenger_updates` (append, keyed by booking_id): fan-out of
   - every passenger on a delayed train: predicted delay (from `train_eta`, delay ≥ 2 min),
   - transfer passengers of a decided connection: the Transfer Message,
   - passengers on the connecting train: the Onboard Message.
   Each row: booking_id, train_id, kind, message, predicted_delay_min, decision, updated_at.

## Serving

- Lightning Tables on `passenger_updates`, `train_eta`, `connection_decisions`.
  Lightning returns every version of a key, so reads use `WHERE booking_id = '...' ORDER BY updated_at DESC LIMIT 1`.
- "My trip" page: small FastAPI app, passenger enters a booking ID, page polls the Lightning Query API
  every 5 s and shows legs, live predicted delay, connection decision and message.
- Fallback / bonus: RTCE MCP in Claude Code ("what's the status of booking VR-0042?").

## Repo

`C:\Dev\confluent-hackaton\streamhouse-ai-day-hackaton` (public on GitHub): `generator/`, `sql/` (DDL + pipeline
in run order), `app/` (My trip page), `README.md` (problem, architecture, how to run, Stream Lineage screenshot).
Credentials come from the deployed quickstart's credential card / credentials.env — never committed.

## Left to the builder

Exact prompt wording, message tone, page styling, number of background trains and passengers (~200).
