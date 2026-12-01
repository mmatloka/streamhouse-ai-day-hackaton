-- The whole journey: each booking's predicted arrival at its FINAL destination, and every wait on the way.
-- `journeys` (from the booking system) carries the route, the timetabled final arrival, and the booking's
-- role at the connection; `journey_forecast` combines it with the live prediction and the agent's decisions.
CREATE TABLE IF NOT EXISTS `journeys` (
  `booking_id` STRING,
  `run_id` STRING,
  `role` STRING COMMENT 'SINGLE | TRANSFER | ONBOARD | ONBOARD_ONWARD',
  `route_summary` STRING,
  `current_train` STRING COMMENT 'Train the passenger is on (or waiting for) now',
  `final_destination` STRING,
  `final_train` STRING,
  `scheduled_final_arrival` TIMESTAMP(3),
  `connection_id` STRING COMMENT 'Connection whose decision affects this journey',
  `change_station` STRING,
  `transfer_buffer_min` INT COMMENT 'Minutes of feeder delay the change absorbs without waiting',
  `onward_train` STRING,
  `onward_slack_min` INT,
  `alternative_delay_min` INT COMMENT 'Extra delay if the connection is missed (next alternative train)'
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted',
      'scan.startup.mode' = 'earliest-offset', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS `journey_forecast` DISTRIBUTED BY HASH(booking_id) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
WITH forecast AS (
  -- Riding a tracked train: single-leg trips, and changes the delay doesn't threaten (no waiting needed)
  SELECT
    j.booking_id, j.run_id, j.route_summary, j.final_destination, j.scheduled_final_arrival,
    CASE WHEN j.role = 'SINGLE' THEN CAST(GREATEST(ROUND(e.predicted_delay_min, 0), 0) AS INT) ELSE 0 END AS final_delay_min,
    CASE WHEN j.role = 'SINGLE' THEN 'No changes on your route.'
         ELSE CONCAT('Your change at ', j.change_station, ' is safe: no train needs to wait for you.') END AS waits,
    e.measured_at AS updated_at
  FROM `journeys` j
  JOIN `train_eta` e ON e.train_id = j.current_train AND e.run_id = j.run_id
  WHERE j.role = 'SINGLE' OR (j.role = 'TRANSFER' AND e.predicted_delay_min <= j.transfer_buffer_min)

  UNION ALL

  -- Affected by a connection decision: the agent's HOLD/DEPART propagates down the whole route
  SELECT
    j.booking_id, j.run_id, j.route_summary, j.final_destination, j.scheduled_final_arrival,
    CASE
      WHEN j.role = 'TRANSFER' AND d.decision = 'HOLD' THEN COALESCE(d.hold_minutes, 0)
      WHEN j.role = 'TRANSFER' THEN j.alternative_delay_min
      WHEN j.role = 'ONBOARD' AND d.decision = 'HOLD' THEN COALESCE(d.hold_minutes, 0)
      WHEN j.role = 'ONBOARD_ONWARD' AND d.decision = 'HOLD' AND COALESCE(d.hold_minutes, 0) > j.onward_slack_min - 2
        THEN j.alternative_delay_min
      ELSE 0
    END AS final_delay_min,
    CASE
      WHEN j.role = 'TRANSFER' AND d.decision = 'HOLD' THEN CONCAT(d.connecting_train, ' waits ', CAST(COALESCE(d.hold_minutes, 0) AS STRING),
        ' min for you at ', d.station, '. No other waits on your route.')
      WHEN j.role = 'TRANSFER' THEN CONCAT(d.connecting_train, ' will not wait at ', d.station,
        '; you continue on the next train (+', CAST(j.alternative_delay_min AS STRING), ' min).')
      WHEN j.role = 'ONBOARD' AND d.decision = 'HOLD' THEN CONCAT(d.connecting_train, ' waits ', CAST(COALESCE(d.hold_minutes, 0) AS STRING),
        ' min at ', d.station, ' for connecting passengers. No other waits on your route.')
      WHEN j.role = 'ONBOARD' THEN CONCAT(d.connecting_train, ' departs ', d.station, ' on time. No waits on your route.')
      WHEN d.decision = 'HOLD' AND COALESCE(d.hold_minutes, 0) <= j.onward_slack_min - 2 THEN CONCAT(d.connecting_train, ' waits ',
        CAST(COALESCE(d.hold_minutes, 0) AS STRING), ' min at ', d.station, '; ', j.onward_train, ' does not need to wait: you keep ',
        CAST(j.onward_slack_min - COALESCE(d.hold_minutes, 0) AS STRING), ' min to change at ', j.change_station, '.')
      WHEN d.decision = 'HOLD' THEN CONCAT(d.connecting_train, ' waits ', CAST(COALESCE(d.hold_minutes, 0) AS STRING), ' min at ', d.station,
        '; your change to ', j.onward_train, ' at ', j.change_station, ' is at risk, next option +', CAST(j.alternative_delay_min AS STRING), ' min.')
      ELSE CONCAT(d.connecting_train, ' departs ', d.station, ' on time; your change to ', j.onward_train, ' at ', j.change_station, ' is safe.')
    END AS waits,
    d.measured_at AS updated_at
  FROM `journeys` j
  JOIN `connection_decisions` d ON d.connection_id = j.connection_id AND d.run_id = j.run_id
  WHERE j.role IN ('TRANSFER', 'ONBOARD', 'ONBOARD_ONWARD')
)
SELECT
  booking_id, run_id, route_summary, final_destination, scheduled_final_arrival,
  TIMESTAMPADD(MINUTE, final_delay_min, scheduled_final_arrival) AS predicted_final_arrival,
  final_delay_min, waits,
  CONCAT('Arrival in ', final_destination, ' ',
    DATE_FORMAT(TIMESTAMPADD(HOUR, 1, TIMESTAMPADD(MINUTE, final_delay_min, scheduled_final_arrival)), 'HH:mm'),
    CASE WHEN final_delay_min >= 1 THEN CONCAT(' (+', CAST(final_delay_min AS STRING), ' min, timetable ',
      DATE_FORMAT(TIMESTAMPADD(HOUR, 1, scheduled_final_arrival), 'HH:mm'), ')') ELSE ' (on time)' END) AS headline,
  updated_at
FROM forecast;
