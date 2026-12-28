-- title: Administrator permissions granted
-- severity: high
-- runbook: Check that this identity should be an administrator. Matches the AWS policy AdministratorAccess, and policies that allow every action on every resource without conditions.
WITH e AS (
  SELECT *, try(json_extract(json_extract_scalar(request_parameters, '$.policyDocument'), '$.Statement')) AS st
  FROM cloudtrail
  WHERE event_time >= current_timestamp - interval '3' day
    AND event_source = 'iam.amazonaws.com'
    AND event_name IN ('AttachUserPolicy', 'AttachRolePolicy', 'AttachGroupPolicy',
                       'PutUserPolicy', 'PutRolePolicy', 'PutGroupPolicy',
                       'CreatePolicy', 'CreatePolicyVersion')
    AND error_code IS NULL
)
SELECT DISTINCT event_id, cast(event_time AS varchar) AS time, event_name,
       coalesce(user_identity.arn, '-') AS arn,
       coalesce(recipient_account_id, '-') AS account, coalesce(aws_region, '-') AS region,
       coalesce(source_ip_address, '-') AS source_ip,
       coalesce(json_extract_scalar(request_parameters, '$.userName'),
                json_extract_scalar(request_parameters, '$.roleName'),
                json_extract_scalar(request_parameters, '$.groupName'),
                json_extract_scalar(request_parameters, '$.policyName'),
                json_extract_scalar(request_parameters, '$.policyArn'), '-') AS target, 1 AS value
FROM e
WHERE json_extract_scalar(request_parameters, '$.policyArn') LIKE '%:iam::aws:policy/AdministratorAccess'
   -- "Statement" can be one object or a list, and so can "Action" and "Resource".
   OR any_match(
        CASE WHEN json_array_length(st) IS NULL THEN ARRAY[st] ELSE cast(st AS array(json)) END,
        s -> json_extract_scalar(s, '$.Effect') = 'Allow'
          AND json_extract(s, '$.Condition') IS NULL
          AND (json_extract_scalar(s, '$.Action') IN ('*', '*:*')
               OR json_array_contains(json_extract(s, '$.Action'), '*')
               OR json_array_contains(json_extract(s, '$.Action'), '*:*'))
          AND (json_extract_scalar(s, '$.Resource') = '*'
               OR json_array_contains(json_extract(s, '$.Resource'), '*')))
