-- Source feeds published by the generator (generator/produce.py). Avro via Schema Registry, append-only.

-- Live position of each train approaching its next station, every 5 seconds.
CREATE TABLE IF NOT EXISTS `train_positions` (
  `train_id` STRING COMMENT 'Train number, e.g. VR 3510',
  `route` STRING COMMENT 'Origin → destination',
  `next_station` STRING COMMENT 'Next stop the train is approaching',
  `km_to_next_station` DOUBLE COMMENT 'Track distance left to the next stop',
  `speed_kph` DOUBLE COMMENT 'Current speed in km/h',
  `scheduled_arrival_next` TIMESTAMP(3) COMMENT 'Timetabled arrival at the next stop (UTC)',
  `run_id` STRING COMMENT 'Generator run, so loops never cross-join',
  `event_time` TIMESTAMP(3) COMMENT 'Reading time (UTC)',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted',
      'scan.startup.mode' = 'earliest-offset', 'value.format' = 'avro-registry');

-- Planned connections at hub stations, with the booking-system load snapshot.
CREATE TABLE IF NOT EXISTS `connections` (
  `connection_id` STRING,
  `station` STRING COMMENT 'Hub where passengers change',
  `feeder_train` STRING COMMENT 'Arriving train passengers change from',
  `connecting_train` STRING COMMENT 'Departing train passengers change to',
  `connecting_route` STRING,
  `scheduled_departure` TIMESTAMP(3) COMMENT 'Connecting train departure (UTC)',
  `platform` STRING,
  `min_transfer_min` INT COMMENT 'Minimum walking time between platforms',
  `onward_slack_min` INT COMMENT 'Slack of the connecting train''s own onward connection',
  `onward_train` STRING,
  `next_alternative_train` STRING,
  `next_alternative_departure` TIMESTAMP(3),
  `transfer_passengers` INT COMMENT 'Booked passengers changing feeder → connecting',
  `onboard_passengers` INT COMMENT 'Passengers already booked on the connecting train',
  `onboard_tight_onward` INT COMMENT 'Of those, passengers with a tight onward connection',
  `run_id` STRING
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted',
      'scan.startup.mode' = 'earliest-offset', 'value.format' = 'avro-registry');

-- Passenger itineraries: first leg, optional change and second leg.
CREATE TABLE IF NOT EXISTS `passenger_trips` (
  `booking_id` STRING,
  `passenger_name` STRING COMMENT 'Synthetic name',
  `leg1_train` STRING,
  `transfer_station` STRING COMMENT 'Null when the trip has one leg',
  `leg2_train` STRING,
  `leg2_departure` TIMESTAMP(3),
  `run_id` STRING
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted',
      'scan.startup.mode' = 'earliest-offset', 'value.format' = 'avro-registry');
