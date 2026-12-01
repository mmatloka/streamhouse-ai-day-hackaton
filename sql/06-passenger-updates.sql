-- Every passenger's live status, fanned out from the predictions and the agent's decisions.
-- Keyed by booking_id; the app and Lightning read the newest row per booking and kind.
--   TRAIN_STATUS      passengers riding a train: live position-based arrival estimate
--   CONNECTION        passengers changing from a late feeder: the agent's transfer message
--   DEPARTURE_CHANGE  passengers on the connecting train: the agent's onboard message (knock-on)
CREATE TABLE IF NOT EXISTS `passenger_updates` DISTRIBUTED BY HASH(booking_id) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
SELECT
  p.booking_id, p.passenger_name, p.run_id, e.train_id,
  CAST('TRAIN_STATUS' AS STRING) AS kind,
  CASE
    WHEN e.predicted_delay_min >= 2 THEN CONCAT(
      e.train_id, ' is running about ', CAST(CAST(ROUND(e.predicted_delay_min, 0) AS INT) AS STRING),
      ' min late. Expected at ', e.next_station, ' ', DATE_FORMAT(TIMESTAMPADD(HOUR, 1, e.predicted_arrival), 'HH:mm'),
      ' instead of ', DATE_FORMAT(TIMESTAMPADD(HOUR, 1, e.scheduled_arrival), 'HH:mm'),
      ' (live estimate from the train''s position, ', CAST(ROUND(e.km_to_next_station, 0) AS STRING), ' km to go).')
    ELSE CONCAT(e.train_id, ' is on time. Expected at ', e.next_station, ' ',
      DATE_FORMAT(TIMESTAMPADD(HOUR, 1, e.predicted_arrival), 'HH:mm'), ' (', CAST(ROUND(e.km_to_next_station, 0) AS STRING), ' km to go).')
  END AS message,
  e.predicted_delay_min AS delay_min,
  CAST(NULL AS STRING) AS decision,
  e.measured_at AS updated_at
FROM `train_eta` e
JOIN `passenger_trips` p ON p.leg1_train = e.train_id AND p.run_id = e.run_id

UNION ALL

SELECT
  p.booking_id, p.passenger_name, p.run_id, d.connecting_train AS train_id,
  CAST('CONNECTION' AS STRING) AS kind,
  d.transfer_message AS message,
  d.feeder_delay_min AS delay_min,
  d.decision,
  d.measured_at AS updated_at
FROM `connection_decisions` d
JOIN `passenger_trips` p
  ON p.leg1_train = d.feeder_train AND p.leg2_train = d.connecting_train AND p.run_id = d.run_id

UNION ALL

SELECT
  p.booking_id, p.passenger_name, p.run_id, d.connecting_train AS train_id,
  CAST('DEPARTURE_CHANGE' AS STRING) AS kind,
  CASE
    WHEN p.leg2_train IS NULL THEN d.onboard_message
    WHEN COALESCE(d.hold_minutes, 0) <= c.onward_slack_min - 2 THEN CONCAT(d.onboard_message, ' Your change to ', p.leg2_train,
      ' at ', p.transfer_station, ' is still safe (', CAST(c.onward_slack_min - COALESCE(d.hold_minutes, 0) AS STRING), ' min to change).')
    ELSE CONCAT(d.onboard_message, ' Your change to ', p.leg2_train, ' at ', p.transfer_station,
      ' is at risk: staff at ', p.transfer_station, ' will direct you.')
  END AS message,
  CAST(d.hold_minutes AS DOUBLE) AS delay_min,
  d.decision,
  d.measured_at AS updated_at
FROM `connection_decisions` d
JOIN `passenger_trips` p ON p.leg1_train = d.connecting_train AND p.run_id = d.run_id
JOIN `connections` c ON c.connection_id = d.connection_id;
