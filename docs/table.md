# The tables

What you can rely on when you query floe's tables or build on top of them. This is about `cloudtrail`.
[GuardDuty findings](#guardduty), [VPC Flow Logs](#vpc-flow-logs), [load balancer access logs](#load-balancers),
[AWS WAF logs](#aws-waf), [DNS queries](#dns-queries) and [S3 access logs](#s3-access-logs) have a section each, and the
same promises.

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

## Load balancers

With `log_source = "alb"`, the table is `alb`. **A row is a request** to an Application Load Balancer, or a WebSocket
connection. AWS writes these logs on a best-effort basis: some requests may not be there.

A column is NULL when the file has a `-` for it. Fields that AWS adds after these are in `_floe_extra` by their position,
as `field_37`.

The client writes the request line and the user agent, and can put anything there. AWS writes a quote as `\x22` and a byte
that is not ASCII as `\xC3`, and floe leaves them so. If a line cannot be told apart all the same, its row has the columns up to `sent_bytes`, and the whole line is in `_floe_extra`:
`json_extract_scalar(_floe_extra, '$.line')`. Bytes that are not UTF-8 become U+FFFD.

"Access log" is the name of the
[field](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/load-balancer-access-logs.html#access-log-entry-format).
Only `event_time` and the first two `_floe_` columns are never NULL.

| Column | Type | Access log |
|---|---|---|
| `event_time` | timestamp | `time`: when the load balancer answered. The table is partitioned by its day |
| `type` | string | `type`: `http`, `https`, `h2`, `grpcs`, `ws` or `wss` |
| `elb` | string | `elb` |
| `client_ip` | string | `client:port`, the address |
| `client_port` | int | `client:port`, the port |
| `target_ip` | string | `target:port`, the address |
| `target_port` | int | `target:port`, the port |
| `request_processing_time` | double | `request_processing_time`, in seconds. -1 when the request did not reach a target |
| `target_processing_time` | double | `target_processing_time` |
| `response_processing_time` | double | `response_processing_time` |
| `elb_status_code` | int | `elb_status_code`. AWS's `000` is 0 |
| `target_status_code` | int | `target_status_code` |
| `received_bytes` | bigint | `received_bytes` |
| `sent_bytes` | bigint | `sent_bytes` |
| `request_line` | string | `request_line`: method, URL and version |
| `user_agent` | string | `user_agent` |
| `ssl_cipher` | string | `ssl_cipher` |
| `ssl_protocol` | string | `ssl_protocol` |
| `target_group_arn` | string | `target_group_arn` |
| `trace_id` | string | `trace_id` |
| `domain_name` | string | `domain_name` |
| `chosen_cert_arn` | string | `chosen_cert_arn` |
| `matched_rule_priority` | int | `matched_rule_priority` |
| `request_creation_time` | timestamp | `request_creation_time` |
| `actions_executed` | string | `actions_executed`: `waf,forward` for example |
| `redirect_url` | string | `redirect_url` |
| `error_reason` | string | `error_reason` |
| `target_port_list` | string | `target:port_list` |
| `target_status_code_list` | string | `target_status_code_list` |
| `classification` | string | `classification` |
| `classification_reason` | string | `classification_reason` |
| `conn_trace_id` | string | `conn_trace_id` |
| `transformed_host` | string | `transformed_host` |
| `transformed_uri` | string | `transformed_uri` |
| `request_transform_status` | string | `request_transform_status` |
| `ip_address` | string | `ip_address`: the one of the load balancer node |
| `target_error_code` | string | `target_error_code` |
| `elb_error_code` | string | `elb_error_code` |
| `_floe_source_key` | string | The S3 key of the file that the request came in |
| `_floe_ingested_at` | timestamp | When floe first took that file |
| `_floe_extra` | string (JSON) | What has no column. NULL when there is nothing |

## AWS WAF

With `log_source = "waf"`, the table is `waf`. **A row is a request that a web ACL looked at**, allowed or not. The columns
that say JSON have the original text. Bytes that are not UTF-8 become U+FFFD.

"WAF" is the name of the [field](https://docs.aws.amazon.com/waf/latest/developerguide/logging-fields.html). Only
`event_time` and the first two `_floe_` columns are never NULL.

| Column | Type | WAF |
|---|---|---|
| `event_time` | timestamp | `timestamp`. The table is partitioned by its day |
| `action` | string | `action`: `ALLOW`, `BLOCK`, `CAPTCHA` or `CHALLENGE` |
| `web_acl_id` | string | `webaclId` |
| `terminating_rule_id` | string | `terminatingRuleId` |
| `terminating_rule_type` | string | `terminatingRuleType` |
| `client_ip` | string | `httpRequest.clientIp` |
| `country` | string | `httpRequest.country` |
| `http_method` | string | `httpRequest.httpMethod` |
| `uri` | string | `httpRequest.uri` |
| `args` | string | `httpRequest.args` |
| `http_version` | string | `httpRequest.httpVersion` |
| `request_id` | string | `httpRequest.requestId`. For a load balancer, the trace ID |
| `headers` | string (JSON) | `httpRequest.headers` |
| `http_source_name` | string | `httpSourceName`: `ALB`, `CF` (CloudFront), `APIGW`... |
| `http_source_id` | string | `httpSourceId` |
| `response_code_sent` | int | `responseCodeSent` |
| `labels` | string (JSON) | `labels` |
| `rule_group_list` | string (JSON) | `ruleGroupList` |
| `rate_based_rule_list` | string (JSON) | `rateBasedRuleList` |
| `non_terminating_matching_rules` | string (JSON) | `nonTerminatingMatchingRules` |
| `terminating_rule_match_details` | string (JSON) | `terminatingRuleMatchDetails` |
| `ja3_fingerprint` | string | `ja3Fingerprint` |
| `ja4_fingerprint` | string | `ja4Fingerprint` |
| `format_version` | int | `formatVersion` |
| `_floe_source_key` | string | The S3 key of the file that the request came in |
| `_floe_ingested_at` | timestamp | When floe first took that file |
| `_floe_extra` | string (JSON) | Every other field, at the place it had. NULL when there is none |

## DNS queries

With `log_source = "dns"`, the table is `dns`. **A row is a DNS query** that something in a VPC made to the Route 53
Resolver. The Resolver only logs unique queries: the ones it answers from its cache are not there.

"Query log" is the name of the
[field](https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/resolver-query-logs-format.html). Only `event_time` and
the first two `_floe_` columns are never NULL.

| Column | Type | Query log |
|---|---|---|
| `event_time` | timestamp | `query_timestamp`, to the second. The table is partitioned by its day |
| `version` | string | `version` |
| `account_id` | string | `account_id` |
| `aws_region` | string | `region` |
| `vpc_id` | string | `vpc_id` |
| `instance_id` | string | `srcids.instance`: the machine that asked. A copy |
| `query_name` | string | `query_name`, with a dot at the end |
| `query_type` | string | `query_type` |
| `query_class` | string | `query_class` |
| `rcode` | string | `rcode`: `NOERROR`, `NXDOMAIN`... |
| `answers` | string (JSON) | `answers` |
| `srcaddr` | string | `srcaddr` |
| `srcport` | int | `srcport` |
| `transport` | string | `transport` |
| `srcids` | string (JSON) | `srcids` |
| `firewall_rule_action` | string | `firewall_rule_action`: `ALERT` or `BLOCK`, when a rule of DNS Firewall matched |
| `firewall_rule_group_id` | string | `firewall_rule_group_id` |
| `firewall_domain_list_id` | string | `firewall_domain_list_id` |
| `_floe_source_key` | string | The S3 key of the file that the query came in |
| `_floe_ingested_at` | timestamp | When floe first took that file |
| `_floe_extra` | string (JSON) | Every other field. NULL when there is none |

## S3 access logs

With `log_source = "s3access"`, the table is `s3access`. **A row is a request to a bucket** that has server access logging
on. AWS writes these logs on a best-effort basis: a request can be missing, or be there twice.

The client writes the request URI, the referer and the user agent, and S3 leaves the quotes in them as they are. The
other columns are right all the same. When it is not clear where the referer ends and the user agent starts, both are NULL
and the whole line is in `_floe_extra`: `json_extract_scalar(_floe_extra, '$.line')`. Bytes that are not UTF-8 become
U+FFFD. Fields that AWS adds after these are in `_floe_extra` by their position, as `field_28`.

"Access log" is the name of the [field](https://docs.aws.amazon.com/AmazonS3/latest/userguide/LogFormat.html). Only
`event_time` and the first two `_floe_` columns are never NULL.

| Column | Type | Access log |
|---|---|---|
| `event_time` | timestamp | Time, to the second. The table is partitioned by its day |
| `bucket_owner` | string | Bucket Owner |
| `bucket` | string | Bucket |
| `remote_ip` | string | Remote IP |
| `requester` | string | Requester: an IAM ARN or a canonical user. NULL when nobody signed the request |
| `request_id` | string | Request ID |
| `operation` | string | Operation: `REST.GET.OBJECT` for example |
| `key` | string | Key, encoded as S3 writes it |
| `request_uri` | string | Request-URI |
| `http_status` | int | HTTP status |
| `error_code` | string | Error Code |
| `bytes_sent` | bigint | Bytes Sent |
| `object_size` | bigint | Object Size |
| `total_time` | bigint | Total Time, in milliseconds |
| `turn_around_time` | bigint | Turn-Around Time, in milliseconds |
| `referer` | string | Referer |
| `user_agent` | string | User-Agent |
| `version_id` | string | Version Id |
| `host_id` | string | Host Id |
| `signature_version` | string | Signature Version |
| `cipher_suite` | string | Cipher Suite |
| `authentication_type` | string | Authentication Type |
| `host_header` | string | Host Header |
| `tls_version` | string | TLS version |
| `access_point_arn` | string | Access Point ARN |
| `acl_required` | string | aclRequired |
| `source_region` | string | Source region |
| `_floe_source_key` | string | The S3 key of the file that the request came in |
| `_floe_ingested_at` | timestamp | When floe first took that file |
| `_floe_extra` | string (JSON) | What has no column. NULL when there is nothing |
