-- title: Port open to the internet
-- severity: high
-- runbook: Close it, or limit it to known addresses. Rules only for port 80 or only for port 443 are not reported. For ModifySecurityGroupRules the log does not say if the rule is inbound or outbound, so every change to 0.0.0.0/0 is reported.
WITH e AS (
  SELECT *,
         coalesce(try(cast(json_extract(request_parameters, '$.ipPermissions.items') AS array(json))), ARRAY[]) AS perms
  FROM cloudtrail
  WHERE event_time >= current_timestamp - interval '3' day
    AND event_source = 'ec2.amazonaws.com'
    AND event_name IN ('AuthorizeSecurityGroupIngress', 'ModifySecurityGroupRules')
    AND error_code IS NULL
    AND regexp_like(request_parameters, '"(0\.0\.0\.0|::)/0"')
)
SELECT DISTINCT event_id, cast(event_time AS varchar) AS time, event_name,
       coalesce(user_identity.arn, '-') AS arn,
       coalesce(recipient_account_id, '-') AS account, coalesce(aws_region, '-') AS region,
       coalesce(source_ip_address, '-') AS source_ip,
       coalesce(json_extract_scalar(request_parameters, '$.groupId'),
                json_extract_scalar(request_parameters, '$.groupName'),
                json_extract_scalar(request_parameters, '$.ModifySecurityGroupRulesRequest.GroupId'), '-') AS target,
       1 AS value
FROM e
WHERE event_name = 'ModifySecurityGroupRules'
   -- The old form of the call has the rule at the top level, without a list.
   OR any_match(
        CASE WHEN cardinality(perms) = 0 THEN ARRAY[json_parse(request_parameters)] ELSE perms END,
        p -> regexp_like(json_format(p), '"(0\.0\.0\.0|::)/0"')
          AND NOT (coalesce(json_extract_scalar(p, '$.fromPort'), '-') IN ('80', '443')
                   AND json_extract_scalar(p, '$.fromPort') = coalesce(json_extract_scalar(p, '$.toPort'), '-')))
