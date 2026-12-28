-- title: No new CloudTrail logs in 24 hours
-- severity: high
-- runbook: The other rules see nothing while this fires. Check that the trail is logging, then the dead-letter queue and the errors of the floe Lambda.
SELECT 'cloudtrail' AS source, 1 AS value
FROM cloudtrail
WHERE event_time >= current_timestamp - interval '3' day
HAVING coalesce(max(event_time), timestamp '1970-01-01') < current_timestamp - interval '1' day
