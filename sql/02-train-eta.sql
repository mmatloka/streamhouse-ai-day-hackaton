-- Predicted arrival from the train's live position, not from timetable checkpoints:
-- every minute, distance left / average speed over that minute. Fast trains run 100+ km between stops,
-- so this reveals a delay long before the train misses a station.
CREATE TABLE IF NOT EXISTS `train_eta` DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
SELECT
  train_id, run_id, route, next_station,
  scheduled_arrival_next AS scheduled_arrival,
  window_end AS measured_at,
  km_to_next_station, avg_speed_kph,
  TIMESTAMPADD(SECOND, CAST(km_to_next_station / avg_speed_kph * 3600 AS INT), window_end) AS predicted_arrival,
  ROUND(TIMESTAMPDIFF(SECOND, scheduled_arrival_next,
        TIMESTAMPADD(SECOND, CAST(km_to_next_station / avg_speed_kph * 3600 AS INT), window_end)) / 60.0, 1)
    AS predicted_delay_min
FROM (
  SELECT
    window_start, window_end, train_id, run_id, route, next_station, scheduled_arrival_next,
    LAST_VALUE(km_to_next_station) AS km_to_next_station,
    GREATEST(AVG(speed_kph), 5.0) AS avg_speed_kph
  FROM TABLE(TUMBLE(TABLE `train_positions`, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
  GROUP BY window_start, window_end, train_id, run_id, route, next_station, scheduled_arrival_next
);
