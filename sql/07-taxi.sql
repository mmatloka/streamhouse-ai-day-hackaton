-- Door-to-door: a passenger orders a taxi from the My trip page; the pickup time follows the train's
-- live predicted arrival plus the walk from the platform to the taxi rank, so it moves with any delay.
CREATE TABLE IF NOT EXISTS `taxi_requests` (
  `booking_id` STRING,
  `train_id` STRING COMMENT 'Train the passenger arrives on',
  `station` STRING COMMENT 'Arrival station with the taxi rank',
  `walk_min` INT COMMENT 'Walk from the platform to the taxi rank',
  `run_id` STRING,
  `requested_at` TIMESTAMP(3)
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted',
      'scan.startup.mode' = 'earliest-offset', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS `taxi_pickups` DISTRIBUTED BY HASH(booking_id) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
SELECT
  t.booking_id, t.run_id, t.train_id, t.station, t.walk_min,
  e.predicted_arrival,
  TIMESTAMPADD(MINUTE, t.walk_min, e.predicted_arrival) AS pickup_at,
  e.predicted_delay_min AS delay_min,
  CONCAT('Your taxi meets you at the ', t.station, ' taxi rank at ',
    DATE_FORMAT(TIMESTAMPADD(HOUR, 1, TIMESTAMPADD(MINUTE, t.walk_min, e.predicted_arrival)), 'HH:mm'),
    ': ', t.train_id, ' arrives ', DATE_FORMAT(TIMESTAMPADD(HOUR, 1, e.predicted_arrival), 'HH:mm'),
    CASE WHEN e.predicted_delay_min >= 2
      THEN CONCAT(' (', CAST(CAST(ROUND(e.predicted_delay_min, 0) AS INT) AS STRING), ' min late, pickup moved with it)')
      ELSE '' END,
    ' + ', CAST(t.walk_min AS STRING), ' min walk.') AS message,
  GREATEST(e.measured_at, t.requested_at) AS updated_at
FROM `taxi_requests` t
JOIN `train_eta` e
  ON e.train_id = t.train_id AND e.run_id = t.run_id AND e.next_station = t.station;
