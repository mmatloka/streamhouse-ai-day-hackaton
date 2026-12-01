-- Door to door. The passenger orders a taxi on My trip; a streaming agent decides WHEN to book (surge:
-- a full train plus another train arriving at once drives prices up), how long the driver waits, the fare,
-- and the ETA home. The pickup then follows the train's live predicted arrival plus the walk to the rank.

-- Taxi-market context per arriving train, from the station / operator systems (generator).
CREATE TABLE IF NOT EXISTS `station_arrivals` (
  `train_id` STRING,
  `station` STRING,
  `alighting_passengers` INT COMMENT 'Passengers getting off this train here',
  `other_train` STRING COMMENT 'Another train arriving at the same time',
  `other_train_passengers` INT,
  `scheduled_arrival` TIMESTAMP(3),
  `run_id` STRING
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted',
      'scan.startup.mode' = 'earliest-offset', 'value.format' = 'avro-registry');

-- Published by the My trip page, with the live prediction at the moment of the request.
CREATE TABLE IF NOT EXISTS `taxi_requests` (
  `booking_id` STRING,
  `train_id` STRING COMMENT 'Train the passenger arrives on',
  `station` STRING COMMENT 'Arrival station with the taxi rank',
  `walk_min` INT COMMENT 'Walk from the platform to the taxi rank',
  `home_area` STRING COMMENT 'Synthetic destination district',
  `drive_min` INT COMMENT 'Drive from the station to home',
  `predicted_arrival` TIMESTAMP(3) COMMENT 'Live predicted train arrival when requested',
  `delay_min` DOUBLE,
  `run_id` STRING,
  `requested_at` TIMESTAMP(3)
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted',
      'scan.startup.mode' = 'earliest-offset', 'value.format' = 'avro-registry');

CREATE AGENT IF NOT EXISTS `taxi_agent`
USING MODEL `llm_textgen_model`
USING PROMPT 'You book station taxis for Vistula Rail passengers. Decide when to place the booking and on what terms.

Surge model at a station taxi rank: the price multiplier rises from 1.0 to up to 2.0 starting 5 minutes before a train arrives and lasting 15 minutes after, scaled by everyone arriving then (people getting off the passenger''s train plus any other train arriving at the same time; about 1 in 5 of them want a taxi; more than 40 taxi seekers means full surge). A booking placed more than 10 minutes before the train arrives locks the normal price. Base fare 12 PLN + 3.2 PLN per minute of driving.
If the train is late or the prediction may still move, ask the driver to wait for free (0 to 10 minutes) instead of booking a later pickup. If the train is more than 25 minutes away, book later (Book At = 12 minutes before predicted arrival) unless surge is likely, in which case book now to lock the price.

OUTPUT FORMAT, exactly these 8 labeled lines, plain text, no markdown:
Decision: [BOOK NOW | BOOK LATER]
Book At: [HH:mm local time the booking is placed]
Pickup Time: [HH:mm local, train arrival + walk]
Driver Waits: [integer minutes of free waiting]
Estimated Fare: [integer PLN]
Home ETA: [HH:mm local]
Message: [max 2 sentences to the passenger: what you booked, why, price, when they get home]
Reasoning: [2 sentences with the surge numbers you weighed]'
WITH ('max_iterations' = '3');

-- One agent decision per taxi request.
CREATE TABLE IF NOT EXISTS `taxi_decisions` DISTRIBUTED BY HASH(booking_id) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
SELECT
  t.booking_id, t.run_id, t.train_id, t.station, t.walk_min, t.drive_min, t.home_area, t.requested_at,
  UPPER(TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Decision:\*{0,2}\s*([A-Za-z ]+)', 1))) AS decision,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Book At:\*{0,2}\s*([^\n]+)', 1)) AS book_at,
  TRY_CAST(TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Driver Waits:\*{0,2}\s*([0-9]+)', 1)) AS INT) AS driver_waits_min,
  TRY_CAST(TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Estimated Fare:\*{0,2}\s*([0-9]+)', 1)) AS INT) AS fare_pln,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Message:\*{0,2}\s*([^\n]+)', 1)) AS message,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Reasoning:\*{0,2}\s*([\s\S]+?)$', 1)) AS reasoning,
  CAST(response AS STRING) AS raw_response
FROM `taxi_requests` t
JOIN `station_arrivals` s ON s.train_id = t.train_id AND s.run_id = t.run_id,
LATERAL TABLE(AI_RUN_AGENT(
  `taxi_agent`,
  CONCAT(
    'Passenger booking ', t.booking_id, ' arrives at ', t.station, ' on ', t.train_id, '.\n',
    'Now: ', DATE_FORMAT(TIMESTAMPADD(HOUR, 1, t.requested_at), 'HH:mm'), ' local.\n',
    'Live predicted train arrival: ', DATE_FORMAT(TIMESTAMPADD(HOUR, 1, t.predicted_arrival), 'HH:mm'), ' local (',
    CAST(ROUND(t.delay_min, 0) AS STRING), ' min late; timetable ', DATE_FORMAT(TIMESTAMPADD(HOUR, 1, s.scheduled_arrival), 'HH:mm'), ').\n',
    'Minutes until arrival: ', CAST(TIMESTAMPDIFF(MINUTE, t.requested_at, t.predicted_arrival) AS STRING), '.\n',
    'Walk from platform to taxi rank: ', CAST(t.walk_min AS STRING), ' min. Drive home to ', t.home_area, ': ', CAST(t.drive_min AS STRING), ' min.\n',
    'Getting off this train here: ', CAST(s.alighting_passengers AS STRING), ' passengers. Other train arriving at the same time: ',
    s.other_train, ' with ', CAST(s.other_train_passengers AS STRING), ' passengers.'
  ),
  MAP['debug', 'true']
));

-- The pickup and the ETA home follow the train's live prediction every minute.
CREATE TABLE IF NOT EXISTS `taxi_pickups` DISTRIBUTED BY HASH(booking_id) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
SELECT
  t.booking_id, t.run_id, t.train_id, t.station, t.walk_min, t.drive_min,
  e.predicted_arrival,
  TIMESTAMPADD(MINUTE, t.walk_min, e.predicted_arrival) AS pickup_at,
  TIMESTAMPADD(MINUTE, t.walk_min + t.drive_min, e.predicted_arrival) AS home_eta,
  e.predicted_delay_min AS delay_min,
  CONCAT('Taxi at the ', t.station, ' rank at ',
    DATE_FORMAT(TIMESTAMPADD(HOUR, 1, TIMESTAMPADD(MINUTE, t.walk_min, e.predicted_arrival)), 'HH:mm'),
    ' (', t.train_id, ' arrives ', DATE_FORMAT(TIMESTAMPADD(HOUR, 1, e.predicted_arrival), 'HH:mm'),
    CASE WHEN e.predicted_delay_min >= 2
      THEN CONCAT(', ', CAST(CAST(ROUND(e.predicted_delay_min, 0) AS INT) AS STRING), ' min late') ELSE '' END,
    ', + ', CAST(t.walk_min AS STRING), ' min walk). Home ',
    DATE_FORMAT(TIMESTAMPADD(HOUR, 1, TIMESTAMPADD(MINUTE, t.walk_min + t.drive_min, e.predicted_arrival)), 'HH:mm'), '.') AS message,
  GREATEST(e.measured_at, t.requested_at) AS updated_at
FROM `taxi_requests` t
JOIN `train_eta` e
  ON e.train_id = t.train_id AND e.run_id = t.run_id AND e.next_station = t.station;
