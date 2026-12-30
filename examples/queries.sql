-- floe: example queries for the CloudTrail table (Athena, engine v3).
-- Table: <glue_database>.cloudtrail (default glue_database = floe; see deploy/terraform/README.md).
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
FROM floe.cloudtrail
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
FROM floe.cloudtrail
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
FROM floe.cloudtrail
WHERE event_time >= current_timestamp - interval '30' day
  AND user_identity.type = 'Root'
ORDER BY event_time DESC;

-- 4. Errors by service and code (where things break)
SELECT event_source,
       error_code,
       count(*) AS errors
FROM floe.cloudtrail
WHERE event_time >= current_timestamp - interval '1' day
  AND error_code IS NOT NULL
GROUP BY event_source, error_code
ORDER BY errors DESC
LIMIT 50;

-- 5. Access denied spikes per hour (a sudden jump usually means a broken role or a probing identity)
SELECT date_trunc('hour', event_time) AS hour,
       count(*) AS denied,
       count(DISTINCT user_identity.arn) AS identities
FROM floe.cloudtrail
WHERE event_time >= current_timestamp - interval '3' day
  AND error_code IN ('AccessDenied', 'AccessDeniedException', 'UnauthorizedOperation')
GROUP BY 1
ORDER BY denied DESC
LIMIT 48;

-- 6. Lineage: which S3 object a given event came from (floe keeps the source key)
SELECT _floe_source_key, count(*) AS events, min(event_time) AS first_event, max(event_time) AS last_event
FROM floe.cloudtrail
WHERE event_time >= timestamp '2026-12-18 00:00:00' AND event_time < timestamp '2026-12-19 00:00:00'
GROUP BY 1
ORDER BY events DESC
LIMIT 20;

-- GuardDuty (log_source = "guardduty", see docs/guide.md). Table: floe_guardduty.guardduty.

-- 7. Open the week: the latest version of each finding, the worst first
SELECT severity, type, title, account_id, aws_region, finding_count, first_seen, last_seen
FROM (
  SELECT *, row_number() OVER (PARTITION BY id ORDER BY event_time DESC) AS version
  FROM floe_guardduty.guardduty
  WHERE event_time >= current_timestamp - interval '7' day
)
WHERE version = 1
ORDER BY severity DESC, last_seen DESC;

-- 8. What else did that access key do? Findings joined with CloudTrail
SELECT DISTINCT g.type, c.event_id, c.event_time, c.event_source, c.event_name, c.source_ip_address, c.error_code
FROM floe_guardduty.guardduty g
JOIN floe.cloudtrail c
  ON c.user_identity.access_key_id = json_extract_scalar(g.resource, '$.accessKeyDetails.accessKeyId')
WHERE g.event_time >= current_timestamp - interval '7' day
  AND c.event_time >= current_timestamp - interval '7' day
ORDER BY c.event_time DESC
LIMIT 200;

-- VPC Flow Logs (log_source = "vpcflow", see docs/guide.md). Table: floe_vpcflow.vpcflow.

-- 9. Who sent the most out of the network yesterday
SELECT srcaddr, dstaddr, dstport, sum(bytes) AS bytes
FROM floe_vpcflow.vpcflow
WHERE event_time >= current_date - interval '1' day AND event_time < current_date
  AND flow_direction = 'egress' AND action = 'ACCEPT'
GROUP BY 1, 2, 3
ORDER BY bytes DESC
LIMIT 50;

-- 10. Who did that machine talk to? Findings about an instance joined with its traffic
SELECT g.type, v.flow_direction, v.srcaddr, v.dstaddr, v.dstport, v.action, sum(v.bytes) AS bytes
FROM (
  SELECT DISTINCT type, json_extract_scalar(resource, '$.instanceDetails.instanceId') AS instance_id
  FROM floe_guardduty.guardduty
  WHERE event_time >= current_timestamp - interval '7' day
) g
JOIN floe_vpcflow.vpcflow v ON v.instance_id = g.instance_id
WHERE v.event_time >= current_timestamp - interval '7' day
GROUP BY 1, 2, 3, 4, 5, 6
ORDER BY bytes DESC
LIMIT 200;

-- Load balancers (log_source = "alb", see docs/guide.md). Table: floe_alb.alb.

-- 11. Who looks for what is not there: addresses with many 4xx today
SELECT client_ip, count(*) AS requests, count(DISTINCT split_part(request_line, ' ', 2)) AS urls,
       max(user_agent) AS a_user_agent
FROM floe_alb.alb
WHERE event_time >= current_date AND elb_status_code BETWEEN 400 AND 499
GROUP BY 1
ORDER BY requests DESC
LIMIT 50;

-- AWS WAF (log_source = "waf", see docs/guide.md). Table: floe_waf.waf.

-- 12. What the rules blocked in the last day
SELECT terminating_rule_id, country, client_ip, count(*) AS requests
FROM floe_waf.waf
WHERE event_time >= current_timestamp - interval '1' day AND action = 'BLOCK'
GROUP BY 1, 2, 3
ORDER BY requests DESC
LIMIT 50;

-- DNS queries (log_source = "dns", see docs/guide.md). Table: floe_dns.dns.

-- 13. Machines that ask for many names that do not exist: malware that looks for its server does this
SELECT instance_id, srcaddr, count(DISTINCT query_name) AS names, min(query_name) AS a_name
FROM floe_dns.dns
WHERE event_time >= current_timestamp - interval '1' day AND rcode = 'NXDOMAIN'
GROUP BY 1, 2
ORDER BY names DESC
LIMIT 50;

-- S3 access logs (log_source = "s3access", see docs/guide.md). Table: floe_s3access.s3access.

-- 14. Who took the most data out of the buckets this week
SELECT bucket, requester, remote_ip, count(*) AS objects, sum(bytes_sent) AS bytes
FROM floe_s3access.s3access
WHERE event_time >= current_timestamp - interval '7' day AND operation = 'REST.GET.OBJECT'
GROUP BY 1, 2, 3
ORDER BY bytes DESC
LIMIT 50;
