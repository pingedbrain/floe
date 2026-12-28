-- title: S3 bucket made public or its public access block removed
-- severity: high
-- runbook: Check that the bucket is meant to be public. If not, turn Block Public Access back on. A policy with a condition is not reported.
WITH e AS (
  SELECT *, json_extract(request_parameters, '$.bucketPolicy.Statement') AS st
  FROM cloudtrail
  WHERE event_time >= current_timestamp - interval '3' day
    AND event_source = 's3.amazonaws.com'
    AND event_name IN ('CreateBucket', 'PutBucketAcl', 'PutBucketPolicy',
                       'PutBucketPublicAccessBlock', 'DeleteBucketPublicAccessBlock',
                       'PutAccountPublicAccessBlock', 'DeleteAccountPublicAccessBlock')
    AND error_code IS NULL
)
SELECT DISTINCT event_id, cast(event_time AS varchar) AS time, event_name,
       coalesce(user_identity.arn, '-') AS arn,
       coalesce(recipient_account_id, '-') AS account, coalesce(aws_region, '-') AS region,
       coalesce(source_ip_address, '-') AS source_ip,
       coalesce(json_extract_scalar(request_parameters, '$.bucketName'), '-') AS target, 1 AS value
FROM e
WHERE event_name IN ('DeleteBucketPublicAccessBlock', 'DeleteAccountPublicAccessBlock')
   OR (event_name IN ('PutBucketPublicAccessBlock', 'PutAccountPublicAccessBlock')
       AND regexp_like(request_parameters, ':\s*"?false'))
   OR (event_name IN ('CreateBucket', 'PutBucketAcl')
       AND regexp_like(request_parameters, 'global/(AllUsers|AuthenticatedUsers)|"(public-read|public-read-write|authenticated-read)"'))
   OR any_match(
        CASE WHEN json_array_length(st) IS NULL THEN ARRAY[st] ELSE cast(st AS array(json)) END,
        s -> json_extract_scalar(s, '$.Effect') = 'Allow'
          AND json_extract(s, '$.Condition') IS NULL
          AND (json_extract_scalar(s, '$.Principal') = '*'
               OR json_extract_scalar(s, '$.Principal.AWS') = '*'
               OR json_array_contains(json_extract(s, '$.Principal.AWS'), '*')))
