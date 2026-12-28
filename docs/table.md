# The table

What you can rely on when you query floe's table or build on top of it.

- **One row per CloudTrail event**, in the Iceberg table `cloudtrail` (setting `table_name`) of the Glue
  database `floe` (setting `glue_database`).
- **Partitioned by day of `event_time`** (hidden partitioning, field `event_day`). Filter on `event_time` and the
  engine reads only those days.
- **Every field of the event is somewhere in the row.** What has no column of its own is in `_floe_extra`.
- **Timestamps are UTC**, with microseconds and without a time zone in the type.
- The table does not have a unique key. floe ingests each file once, so an event appears once per time that
  CloudTrail delivered it. With two trails into the same bucket an event comes twice: use `event_id` to tell.

## Version

The table property `floe.schema-version` says which columns to expect. It is `1`. A table created before floe
0.3 does not have the property and has the same columns.

```sql
SHOW TBLPROPERTIES floe.cloudtrail;
```

Within a major version of floe, and also between the 0.x versions from 0.3 on:

- Columns are only added, at the end, and they accept NULL. The version goes up by one.
- No column is removed or renamed, and none changes its type or its meaning.
- A field can move from `_floe_extra` to a new column of its own. The changelog says so, and rows that are
  already in the table stay as they are.

You can add columns with `ALTER TABLE ... ADD COLUMNS`: floe leaves them NULL. Do not remove or rename floe's:
files fail until the column is back.

## Columns

"CloudTrail" is the name of the field in the
[event record](https://docs.aws.amazon.com/awscloudtrail/latest/userguide/cloudtrail-event-reference-record-contents.html).
Only `event_id`, `event_time` and the first two `_floe_` columns are never NULL: a file with an event that has no
`eventID` or no valid `eventTime` is not ingested, and its alarm goes on.

| Column | Type | CloudTrail |
|---|---|---|
| `event_id` | string | `eventID` |
| `event_time` | timestamp | `eventTime` |
| `event_version` | string | `eventVersion` |
| `event_source` | string | `eventSource`, for example `s3.amazonaws.com` |
| `event_name` | string | `eventName` |
| `aws_region` | string | `awsRegion` |
| `source_ip_address` | string | `sourceIPAddress`. For calls made by AWS services it is a DNS name |
| `user_agent` | string | `userAgent` |
| `user_identity` | struct | `userIdentity`, below |
| `error_code` | string | `errorCode`. NULL when the call worked |
| `error_message` | string | `errorMessage` |
| `request_parameters` | string (JSON) | `requestParameters`, the original text |
| `response_elements` | string (JSON) | `responseElements`, the original text |
| `additional_event_data` | string (JSON) | `additionalEventData`, the original text |
| `request_id` | string | `requestID` |
| `shared_event_id` | string | `sharedEventID` |
| `read_only` | boolean | `readOnly` |
| `management_event` | boolean | `managementEvent` |
| `event_type` | string | `eventType` |
| `event_category` | string | `eventCategory` |
| `recipient_account_id` | string | `recipientAccountId` |
| `resources` | array of struct | `resources`: `arn`, `account_id`, `type` |
| `tls_details` | struct | `tlsDetails`: `tls_version`, `cipher_suite`, `client_provided_host_header` |
| `_floe_source_key` | string | The S3 key of the file that the event came in |
| `_floe_ingested_at` | timestamp | When floe first took that file |
| `_floe_extra` | string (JSON) | Everything else in the event, below. NULL when there is nothing else |

`user_identity` has `type`, `principal_id`, `arn`, `account_id`, `access_key_id`, `user_name`, `invoked_by` and
`session_context`. In `session_context`, `attributes` has `mfa_authenticated` (string) and `creation_date`
(timestamp), and `session_issuer` has `type`, `principal_id`, `arn`, `account_id` and `user_name`.

## `_floe_extra`

A JSON object with the fields that have no column, each one where it was in the event. If AWS adds a field, it is
here from the first day.

| In the event | How to read it |
|---|---|
| A new field at the top, such as `vpcEndpointId` | `json_extract_scalar(_floe_extra, '$.vpcEndpointId')` |
| The IAM Identity Center user | `json_extract_scalar(_floe_extra, '$.userIdentity.onBehalfOf.userId')` |
| The source identity of a role session | `json_extract_scalar(_floe_extra, '$.userIdentity.sessionContext.sourceIdentity')` |
| A field of a resource | `json_extract_scalar(_floe_extra, '$.resources[0].ARNPrefix')`, with the position it has in `resources` |

- A `creationDate` of the session that is not an ISO 8601 date gives NULL in its column and stays here as it came.
- **Rows ingested before 0.3** have only the fields from the top of the event. The unknown ones inside `userIdentity`,
  `tlsDetails` and `resources` were dropped. To get them for old events, ingest their files into a new table.
