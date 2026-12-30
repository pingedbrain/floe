# The tables

What you can rely on when you query floe's tables or build on top of them. This is about `cloudtrail`.
[GuardDuty findings](#guardduty) and [VPC Flow Logs](#vpc-flow-logs) have a section each, and the same promises.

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

## GuardDuty

With `log_source = "guardduty"`, the table is `guardduty`. **A row is a finding as it was at one moment.** When the
same thing happens again GuardDuty updates the finding and exports it again, with the same `id` and a higher
`finding_count`, and that is a new row. For the latest state of each one:

```sql
SELECT * FROM (
  SELECT *, row_number() OVER (PARTITION BY id ORDER BY event_time DESC) AS version
  FROM floe_guardduty.guardduty
) WHERE version = 1;
```

"GuardDuty" is the name of the field in the
[finding](https://docs.aws.amazon.com/guardduty/latest/APIReference/API_Finding.html), as it comes in the exported
file. Only `id`, `event_time` and the first two `_floe_` columns are never NULL.

| Column | Type | GuardDuty |
|---|---|---|
| `id` | string | `id` |
| `event_time` | timestamp | `updatedAt`. The table is partitioned by its day |
| `created_at` | timestamp | `createdAt` |
| `type` | string | `type`, for example `CryptoCurrency:EC2/BitcoinTool.B!DNS` |
| `severity` | double | `severity` |
| `confidence` | double | `confidence` |
| `title` | string | `title` |
| `description` | string | `description` |
| `account_id` | string | `accountId` |
| `aws_region` | string | `region` |
| `aws_partition` | string | `partition` |
| `arn` | string | `arn` |
| `schema_version` | string | `schemaVersion` |
| `resource_type` | string | `resource.resourceType` |
| `action_type` | string | `service.action.actionType` |
| `finding_count` | bigint | `service.count`: times that it was seen |
| `first_seen` | timestamp | `service.eventFirstSeen` |
| `last_seen` | timestamp | `service.eventLastSeen` |
| `resource` | string (JSON) | `resource`, the original text |
| `service` | string (JSON) | `service`, the original text |
| `_floe_source_key` | string | The S3 key of the file that the finding came in |
| `_floe_ingested_at` | timestamp | When floe first took that file |
| `_floe_extra` | string (JSON) | Every other field, such as `associatedAttackSequenceArn`. NULL when there is none |

The columns that come from inside `resource` and `service` are copies: the original is still there. Sample findings
have `json_extract(service, '$.additionalInfo.sample')` = `true`.

## VPC Flow Logs

With `log_source = "vpcflow"`, the table is `vpcflow`. **A row is a flow log record**: the traffic between two
addresses and ports, in one direction, through one network interface, during a minute or up to ten. A record has no
id. Records that say `NODATA` (nothing happened) or `SKIPDATA` (AWS lost some) are rows too: filter with
`log_status = 'OK'` when you count.

Each flow log chooses its fields. A column is NULL when the flow log does not have that field, or when the file has a
`-` for it. Fields that have no column, such as the ones of ECS and EKS, are in `_floe_extra` with their AWS name:
`json_extract_scalar(_floe_extra, '$["ecs-service-name"]')`.

"Flow log" is the name of the
[field](https://docs.aws.amazon.com/vpc/latest/userguide/flow-log-records.html#flow-logs-fields). Only `event_time` and
the first two `_floe_` columns are never NULL.

| Column | Type | Flow log |
|---|---|---|
| `event_time` | timestamp | `start`. The table is partitioned by its day |
| `end_time` | timestamp | `end` |
| `version` | int | `version` |
| `account_id` | string | `account-id` |
| `interface_id` | string | `interface-id` |
| `srcaddr` | string | `srcaddr` |
| `dstaddr` | string | `dstaddr` |
| `srcport` | int | `srcport` |
| `dstport` | int | `dstport` |
| `protocol` | int | `protocol`: 6 is TCP, 17 is UDP, 1 is ICMP |
| `packets` | bigint | `packets` |
| `bytes` | bigint | `bytes` |
| `action` | string | `action`: `ACCEPT` or `REJECT` |
| `log_status` | string | `log-status`: `OK`, `NODATA` or `SKIPDATA` |
| `vpc_id` | string | `vpc-id` |
| `subnet_id` | string | `subnet-id` |
| `instance_id` | string | `instance-id` |
| `tcp_flags` | int | `tcp-flags`: 2 is SYN, 18 is SYN-ACK, 1 is FIN, 4 is RST, added up |
| `type` | string | `type`: `IPv4`, `IPv6` or `EFA` |
| `pkt_srcaddr` | string | `pkt-srcaddr`: the original source, behind a NAT gateway for example |
| `pkt_dstaddr` | string | `pkt-dstaddr` |
| `aws_region` | string | `region` |
| `az_id` | string | `az-id` |
| `sublocation_type` | string | `sublocation-type` |
| `sublocation_id` | string | `sublocation-id` |
| `pkt_src_aws_service` | string | `pkt-src-aws-service` |
| `pkt_dst_aws_service` | string | `pkt-dst-aws-service` |
| `flow_direction` | string | `flow-direction`: `ingress` or `egress` |
| `traffic_path` | int | `traffic-path` |
| `reject_reason` | string | `reject-reason` |
| `_floe_source_key` | string | The S3 key of the file that the record came in |
| `_floe_ingested_at` | timestamp | When floe first took that file |
| `_floe_extra` | string (JSON) | Every other field that has a value. NULL when there is none |
