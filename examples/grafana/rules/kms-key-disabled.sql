-- title: KMS key disabled or scheduled for deletion
-- severity: high
-- runbook: If it was not planned, cancel the deletion before the waiting period ends (7 to 30 days) or enable the key again. After that, the data it encrypted is lost.
SELECT DISTINCT event_id, cast(event_time AS varchar) AS time, event_name,
       coalesce(user_identity.arn, '-') AS arn,
       coalesce(recipient_account_id, '-') AS account, coalesce(aws_region, '-') AS region,
       coalesce(source_ip_address, '-') AS source_ip,
       coalesce(json_extract_scalar(request_parameters, '$.keyId'), '-') AS target, 1 AS value
FROM cloudtrail
WHERE event_time >= current_timestamp - interval '3' day
  AND event_source = 'kms.amazonaws.com'
  AND event_name IN ('ScheduleKeyDeletion', 'DisableKey', 'DeleteImportedKeyMaterial')
  AND error_code IS NULL
