-- floe: example queries for the CloudTrail table (Athena, engine v3).
-- Table: <glue_database>.cloudtrail (default glue_database = floe_e2e; see deploy/terraform/README.md).
-- Always filter on event_time so Iceberg prunes the day partitions and files (hidden partitioning: no event_day column in SQL).
-- Replace the database name and the time window before running.

-- 1. Who deleted what (last 7 days)
SELECT event_time,
       user_identity.type                  AS identity_type,
       user_identity.arn                   AS arn,
       event_source,
       event_name,
       aws_region,
       source_ip_address,
       request_parameters
FROM floe_e2e.cloudtrail
WHERE event_time >= current_timestamp - interval '7' day
  AND event_name LIKE 'Delete%'
  AND read_only = false
ORDER BY event_time DESC
LIMIT 200;

-- 2. Console logins without MFA (the MFA flag is inside additional_event_data, a JSON string)
SELECT event_time,
       user_identity.arn AS arn,
       source_ip_address,
       json_extract_scalar(additional_event_data, '$.MFAUsed') AS mfa_used,
       json_extract_scalar(response_elements, '$.ConsoleLogin') AS result
FROM floe_e2e.cloudtrail
WHERE event_time >= current_timestamp - interval '30' day
  AND event_name = 'ConsoleLogin'
  AND json_extract_scalar(additional_event_data, '$.MFAUsed') = 'No'
ORDER BY event_time DESC;

-- 3. Root account usage (any API call or login made as root)
SELECT event_time,
       event_source,
       event_name,
       aws_region,
       source_ip_address,
       user_agent
FROM floe_e2e.cloudtrail
WHERE event_time >= current_timestamp - interval '30' day
  AND user_identity.type = 'Root'
ORDER BY event_time DESC;

-- 4. Errors by service and code (where things break)
SELECT event_source,
       error_code,
       count(*) AS errors
FROM floe_e2e.cloudtrail
WHERE event_time >= current_timestamp - interval '1' day
  AND error_code IS NOT NULL
GROUP BY event_source, error_code
ORDER BY errors DESC
LIMIT 50;

-- 5. Access denied spikes per hour (a sudden jump usually means a broken role or a probing identity)
SELECT date_trunc('hour', event_time) AS hour,
       count(*) AS denied,
       count(DISTINCT user_identity.arn) AS identities
FROM floe_e2e.cloudtrail
WHERE event_time >= current_timestamp - interval '3' day
  AND error_code IN ('AccessDenied', 'AccessDeniedException', 'UnauthorizedOperation')
GROUP BY 1
ORDER BY denied DESC
LIMIT 48;

-- 6. Lineage: which S3 object a given event came from (floe keeps the source key)
SELECT _floe_source_key, count(*) AS events, min(event_time) AS first_event, max(event_time) AS last_event
FROM floe_e2e.cloudtrail
WHERE event_time >= timestamp '2026-12-18 00:00:00' AND event_time < timestamp '2026-12-19 00:00:00'
GROUP BY 1
ORDER BY events DESC
LIMIT 20;
