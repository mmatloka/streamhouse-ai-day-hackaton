# Train Connection Guardian Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Passengers on multi-train trips get live predicted delays, a HOLD/DEPART connection decision from a streaming agent, and knock-on explanations, served from Lightning Tables.

**Architecture:** Python generator → Kafka (Avro) → Flink SQL (`train_eta` → `connection_risk` → `AI_RUN_AGENT` → `connection_decisions` → `passenger_updates`) → Lightning Tables → "My trip" FastAPI page.

**Tech Stack:** Python 3.12 + uv, confluent-kafka (Avro/SR), Confluent Cloud Flink SQL, hosted Claude (`llm_textgen_model`), Lightning Query API, FastAPI.

**Spec:** `docs/superpowers/specs/2026-12-01-train-connection-guardian-design.md`

## Global Constraints

- Deadline 12:30 GMT 2026-12-01: favor working end-to-end over polish.
- Synthetic data only; fictional operator "Vistula Rail". No secrets in the repo: credentials come from the quickstart credential card (`F1_*` keys) via `--creds` / `TRAIN_CARD` env, gitignored.
- `AI_RUN_AGENT` input must be append-only; every pipeline table is `'changelog.mode' = 'append'`.
- Windows: `encoding="utf-8"` on text IO.
- Flink SQL runs with the quickstart's `uv run f1-sql --file <path>` (from the quickstart checkout).

## Review Focus

- Generator restarts (loop): a new run publishes `connections`/`passenger_trips` again → duplicate join rows. Use a per-run `run_id` suffix in IDs so runs don't cross-join.
- Train stopped (speed 0) → division by zero in ETA. Clamp avg speed to ≥ 5 km/h in SQL.
- Lightning returns all versions → page must take newest by `updated_at`.
- Unknown booking ID on the page → friendly "not found", not a 500.
- Agent output with markdown bold → regex tolerates `\*{0,2}` (pit_decisions pattern).

---

### Task 1: Generator (scenario + producer)

**Files:**
- Create: `pyproject.toml` (deps: confluent-kafka[avro], fastapi, uvicorn, requests, python-dotenv, pytest), `generator/scenario.py`, `generator/produce.py`, `tests/test_scenario.py`, `.gitignore`

**Interfaces:**
- Produces: `Scenario(start: datetime, seed: int)` with `.connections() -> list[dict]`, `.passengers() -> list[dict]`, `.positions(now: datetime) -> list[dict]` (one per moving train); records match the source DDL in Task 2 exactly.
- `uv run python -m generator.produce --creds <card.env> [--seed 7] [--loop]` publishes connections + passengers once per run, then positions every 5 s for ~15 min.

- [ ] Test: `test_feeder_delay_grows` — VR 3510 at t+0 has km_to_next≈40, speed≈160; after slowdown (t+3 min) speed≈50 so predicted delay (km/speed vs scheduled) ≥ 8 min by t+6 min.
- [ ] Test: `test_connection_counts_match_passengers` — `transfer_passengers` for VR3510→VR1402 equals number of passengers with leg1=VR3510, leg2=VR1402.
- [ ] Implement scenario: trains VR 3510 (feeder, slows), VR 1402 (connecting, waiting at Warszawa Centralna), VR 6120 (onward from Kraków), on-time pair VR 2210 → VR 4417 at Poznań Główny; ~200 passengers. IDs suffixed with run_id.
- [ ] Implement produce.py: Avro via SR latest schema (same as quickstart race simulator), keys = train_id / booking_id / connection_id.
- [ ] `uv run pytest` passes; commit.

### Task 2: Source tables

**Files:** Create `sql/01-source-tables.sql` (train_positions with WATERMARK event_time - 5 s, connections, passenger_trips; avro-registry, append, earliest-offset).

- [ ] Run via f1-sql; `SHOW TABLES` lists the three. Run generator; `SELECT * FROM train_positions LIMIT 5` returns rows. Commit.

### Task 3: train_eta + connection_risk

**Files:** Create `sql/02-train-eta.sql`, `sql/03-connection-risk.sql`.

- `train_eta`: TUMBLE 1 min by train_id, next_station; `LAST_VALUE(km_to_next_station)`, `GREATEST(AVG(speed_kph),5)`; predicted_arrival = window_end + km/speed hours (TIMESTAMPADD SECOND); predicted_delay_min.
- `connection_risk`: interval join train_eta ⋈ connections (connections has event_time = publish time; use regular inner join of append streams), `at_risk` filter.
- [ ] Rows appear in both within ~2 min of generator start; VR 3510 at_risk after the slowdown. Commit.

### Task 4: Agent + connection_decisions

**Files:** Create `sql/04-agent.sql` (CREATE AGENT connection_hold_agent USING MODEL llm_textgen_model, labeled lines: Decision, Hold Minutes, Transfer Message, Onboard Message, Reasoning), `sql/05-connection-decisions.sql` (AI_RUN_AGENT + REGEXP_EXTRACT).
- [ ] `SELECT decision, hold_minutes, transfer_message FROM connection_decisions` shows HOLD/DEPART rows. Commit.

### Task 5: passenger_updates

**Files:** Create `sql/06-passenger-updates.sql` — one statement with UNION ALL of three append joins (delay notice from train_eta ≥ 2 min; transfer message; onboard message), key booking_id, updated_at.
- [ ] Rows per booking; commit.

### Task 6: Lightning + My trip page

**Files:** Create `app/main.py`, `app/static/index.html`, `tests/test_app.py`.
- Enable Lightning (`confluent rtce rtce-topic create` or Console) on passenger_updates, train_eta, connection_decisions.
- `GET /api/trip/{booking_id}` → Lightning query `SELECT * FROM passenger_updates WHERE booking_id = '<id>' ORDER BY updated_at DESC LIMIT 5` (escape quotes); 404 when empty.
- [ ] Test: `test_newest_update_first`, `test_unknown_booking_404` (Lightning client mocked).
- [ ] Page polls every 5 s; commit.

### Task 7: README + push

- [ ] README: problem, architecture diagram (text), how to run, Stream Lineage screenshot placeholder. Push to `origin master`.
