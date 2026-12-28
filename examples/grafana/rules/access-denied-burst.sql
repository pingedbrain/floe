-- title: Many access denied errors from one identity
-- severity: medium
-- runbook: Usually a broken role or a new deploy. If it is a person or a key trying many services, treat it as a stolen credential. The limit is 20 per identity and hour; change it to fit your account.
SELECT coalesce(user_identity.session_context.session_issuer.arn, user_identity.arn,
                user_identity.principal_id, user_identity.invoked_by, '-') AS arn,
       coalesce(recipient_account_id, '-') AS account,
       cast(date_trunc('hour', event_time) AS varchar) AS hour,
       count(*) AS value
FROM cloudtrail
WHERE event_time >= current_timestamp - interval '3' day
  AND (error_code LIKE '%AccessDenied%' OR error_code LIKE '%UnauthorizedOperation%')
GROUP BY 1, 2, 3
HAVING count(*) >= 20
