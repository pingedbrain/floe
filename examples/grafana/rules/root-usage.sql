-- title: Root user activity
-- severity: critical
-- runbook: Ask the account owner. If nobody did it, reset the root password, delete any root access key and review the session. One alert per account, source IP and hour.
SELECT coalesce(recipient_account_id, '-') AS account,
       coalesce(source_ip_address, '-') AS source_ip,
       cast(date_trunc('hour', event_time) AS varchar) AS hour,
       count(*) AS value
FROM cloudtrail
WHERE event_time >= current_timestamp - interval '3' day
  AND user_identity.type = 'Root'
  AND user_identity.invoked_by IS NULL
  AND coalesce(event_type, '-') <> 'AwsServiceEvent'
GROUP BY 1, 2, 3
