-- title: Console login without MFA
-- severity: high
-- runbook: Turn on MFA for this user. Federated and SSO logins are left out: their MFA happens at the identity provider and CloudTrail cannot see it.
SELECT DISTINCT event_id, cast(event_time AS varchar) AS time, event_name,
       coalesce(user_identity.arn, '-') AS arn,
       coalesce(recipient_account_id, '-') AS account, coalesce(aws_region, '-') AS region,
       coalesce(source_ip_address, '-') AS source_ip, 1 AS value
FROM cloudtrail
WHERE event_time >= current_timestamp - interval '3' day
  AND event_name = 'ConsoleLogin'
  AND user_identity.type IN ('IAMUser', 'Root')
  AND json_extract_scalar(response_elements, '$.ConsoleLogin') = 'Success'
  AND json_extract_scalar(additional_event_data, '$.MFAUsed') = 'No'
