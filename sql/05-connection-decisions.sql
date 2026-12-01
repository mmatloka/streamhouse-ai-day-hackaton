-- One agent decision per at-risk connection per minute, so the answer follows the latest prediction.
CREATE TABLE IF NOT EXISTS `connection_decisions` DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
SELECT
  r.connection_id, r.run_id, r.station, r.feeder_train, r.connecting_train, r.platform,
  r.feeder_delay_min, r.hold_needed_min, r.measured_at,
  UPPER(TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Decision:\*{0,2}\s*([A-Za-z]+)', 1))) AS decision,
  TRY_CAST(TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Hold Minutes:\*{0,2}\s*([0-9]+)', 1)) AS INT) AS hold_minutes,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Transfer Message:\*{0,2}\s*([^\n]+)', 1)) AS transfer_message,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Onboard Message:\*{0,2}\s*([^\n]+)', 1)) AS onboard_message,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Reasoning:\*{0,2}\s*([\s\S]+?)$', 1)) AS reasoning,
  CAST(response AS STRING) AS raw_response
FROM `connection_risk` r,
LATERAL TABLE(AI_RUN_AGENT(
  `connection_hold_agent`,
  CONCAT(
    'CONNECTION at ', r.station, ' (platform ', r.platform, ')\n',
    'Feeder train ', r.feeder_train, ': predicted arrival ', DATE_FORMAT(TIMESTAMPADD(HOUR, 1, r.feeder_predicted_arrival), 'HH:mm'),
    ' local, ', CAST(r.feeder_delay_min AS STRING), ' min late (live position-based prediction)\n',
    'Connecting train ', r.connecting_train, ' (', r.connecting_route, '): scheduled departure ',
    DATE_FORMAT(TIMESTAMPADD(HOUR, 1, r.scheduled_departure), 'HH:mm'), ' local\n',
    'Minimum transfer time: ', CAST(r.min_transfer_min AS STRING), ' min. Hold needed for transfer: ', CAST(r.hold_needed_min AS STRING), ' min\n',
    'Transfer passengers (feeder -> connecting): ', CAST(r.transfer_passengers AS STRING), '\n',
    'Passengers on the connecting train: ', CAST(r.onboard_passengers AS STRING), ', of whom ', CAST(r.onboard_tight_onward AS STRING),
    ' continue on ', r.onward_train, ' with an onward slack of ', CAST(r.onward_slack_min AS STRING), ' min\n',
    'Next alternative for transfer passengers: ', r.next_alternative_train, ' at ',
    DATE_FORMAT(TIMESTAMPADD(HOUR, 1, r.next_alternative_departure), 'HH:mm'), ' local from the same station'
  ),
  MAP['debug', 'true']
));
