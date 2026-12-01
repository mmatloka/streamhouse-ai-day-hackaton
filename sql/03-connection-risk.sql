-- Connections whose transfer no longer fits: predicted feeder arrival + minimum transfer time is after
-- the connecting train's departure. Inner join of two append-only streams stays append-only, so the
-- agent (AI_RUN_AGENT) can read it.
CREATE TABLE IF NOT EXISTS `connection_risk` DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
SELECT
  c.connection_id, c.run_id, c.station, c.feeder_train, c.connecting_train, c.connecting_route, c.platform,
  c.scheduled_departure, c.min_transfer_min, c.onward_slack_min, c.onward_train,
  c.next_alternative_train, c.next_alternative_departure,
  c.transfer_passengers, c.onboard_passengers, c.onboard_tight_onward,
  e.predicted_arrival AS feeder_predicted_arrival,
  e.predicted_delay_min AS feeder_delay_min,
  e.measured_at,
  CAST(CEIL(TIMESTAMPDIFF(SECOND, c.scheduled_departure,
       TIMESTAMPADD(MINUTE, c.min_transfer_min, e.predicted_arrival)) / 60.0) AS INT) AS hold_needed_min
FROM `train_eta` e
JOIN `connections` c
  ON e.train_id = c.feeder_train AND e.run_id = c.run_id AND e.next_station = c.station
WHERE TIMESTAMPADD(MINUTE, c.min_transfer_min, e.predicted_arrival) > c.scheduled_departure;
