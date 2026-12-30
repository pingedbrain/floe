use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};

const FIELD_ID: &str = "PARQUET:field_id";

fn field(name: &str, dt: DataType, nullable: bool, id: i32) -> Field {
    Field::new(name, dt, nullable)
        .with_metadata(HashMap::from([(FIELD_ID.to_string(), id.to_string())]))
}

fn strct(fields: Vec<Field>) -> DataType {
    DataType::Struct(Fields::from(fields))
}

fn timestamp() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, None)
}

/// Arrow schema of the `cloudtrail` table. Every field carries its Iceberg id in
/// `PARQUET:field_id`; floe converts it with `arrow_schema_to_schema`.
pub fn cloudtrail_schema() -> SchemaRef {
    let user_identity = strct(vec![
        field("type", DataType::Utf8, true, 100),
        field("principal_id", DataType::Utf8, true, 101),
        field("arn", DataType::Utf8, true, 102),
        field("account_id", DataType::Utf8, true, 103),
        field("access_key_id", DataType::Utf8, true, 104),
        field("user_name", DataType::Utf8, true, 105),
        field("invoked_by", DataType::Utf8, true, 106),
        field(
            "session_context",
            strct(vec![
                field(
                    "attributes",
                    strct(vec![
                        field("mfa_authenticated", DataType::Utf8, true, 112),
                        field("creation_date", timestamp(), true, 113),
                    ]),
                    true,
                    110,
                ),
                field(
                    "session_issuer",
                    strct(vec![
                        field("type", DataType::Utf8, true, 114),
                        field("principal_id", DataType::Utf8, true, 115),
                        field("arn", DataType::Utf8, true, 116),
                        field("account_id", DataType::Utf8, true, 117),
                        field("user_name", DataType::Utf8, true, 118),
                    ]),
                    true,
                    111,
                ),
            ]),
            true,
            107,
        ),
    ]);

    let resource = strct(vec![
        field("arn", DataType::Utf8, true, 141),
        field("account_id", DataType::Utf8, true, 142),
        field("type", DataType::Utf8, true, 143),
    ]);
    let resources = DataType::List(Arc::new(field("element", resource, true, 140)));

    let tls_details = strct(vec![
        field("tls_version", DataType::Utf8, true, 150),
        field("cipher_suite", DataType::Utf8, true, 151),
        field("client_provided_host_header", DataType::Utf8, true, 152),
    ]);

    Arc::new(Schema::new(vec![
        field("event_id", DataType::Utf8, false, 1),
        field("event_time", timestamp(), false, 2),
        field("event_version", DataType::Utf8, true, 3),
        field("event_source", DataType::Utf8, true, 4),
        field("event_name", DataType::Utf8, true, 5),
        field("aws_region", DataType::Utf8, true, 6),
        field("source_ip_address", DataType::Utf8, true, 7),
        field("user_agent", DataType::Utf8, true, 8),
        field("user_identity", user_identity, true, 9),
        field("error_code", DataType::Utf8, true, 10),
        field("error_message", DataType::Utf8, true, 11),
        field("request_parameters", DataType::Utf8, true, 12),
        field("response_elements", DataType::Utf8, true, 13),
        field("additional_event_data", DataType::Utf8, true, 14),
        field("request_id", DataType::Utf8, true, 15),
        field("shared_event_id", DataType::Utf8, true, 16),
        field("read_only", DataType::Boolean, true, 17),
        field("management_event", DataType::Boolean, true, 18),
        field("event_type", DataType::Utf8, true, 19),
        field("event_category", DataType::Utf8, true, 20),
        field("recipient_account_id", DataType::Utf8, true, 21),
        field("resources", resources, true, 22),
        field("tls_details", tls_details, true, 23),
        field("_floe_source_key", DataType::Utf8, false, 24),
        field("_floe_ingested_at", timestamp(), false, 25),
        field("_floe_extra", DataType::Utf8, true, 26),
    ]))
}

/// Arrow schema of the `guardduty` table, with its Iceberg ids as in `cloudtrail_schema`. A row is a
/// finding as it was at `event_time`, its `updatedAt`.
pub fn guardduty_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        field("id", DataType::Utf8, false, 1),
        field("event_time", timestamp(), false, 2),
        field("created_at", timestamp(), true, 3),
        field("type", DataType::Utf8, true, 4),
        field("severity", DataType::Float64, true, 5),
        field("confidence", DataType::Float64, true, 6),
        field("title", DataType::Utf8, true, 7),
        field("description", DataType::Utf8, true, 8),
        field("account_id", DataType::Utf8, true, 9),
        field("aws_region", DataType::Utf8, true, 10),
        field("aws_partition", DataType::Utf8, true, 11),
        field("arn", DataType::Utf8, true, 12),
        field("schema_version", DataType::Utf8, true, 13),
        field("resource_type", DataType::Utf8, true, 14),
        field("action_type", DataType::Utf8, true, 15),
        field("finding_count", DataType::Int64, true, 16),
        field("first_seen", timestamp(), true, 17),
        field("last_seen", timestamp(), true, 18),
        field("resource", DataType::Utf8, true, 19),
        field("service", DataType::Utf8, true, 20),
        field("_floe_source_key", DataType::Utf8, false, 21),
        field("_floe_ingested_at", timestamp(), false, 22),
        field("_floe_extra", DataType::Utf8, true, 23),
    ]))
}

/// Arrow schema of the `vpcflow` table, with its Iceberg ids as in `cloudtrail_schema`. A row is a flow
/// log record, and `event_time` is its `start`. Fields that have no column go to `_floe_extra`.
pub fn vpcflow_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        field("event_time", timestamp(), false, 1),
        field("end_time", timestamp(), true, 2),
        field("version", DataType::Int32, true, 3),
        field("account_id", DataType::Utf8, true, 4),
        field("interface_id", DataType::Utf8, true, 5),
        field("srcaddr", DataType::Utf8, true, 6),
        field("dstaddr", DataType::Utf8, true, 7),
        field("srcport", DataType::Int32, true, 8),
        field("dstport", DataType::Int32, true, 9),
        field("protocol", DataType::Int32, true, 10),
        field("packets", DataType::Int64, true, 11),
        field("bytes", DataType::Int64, true, 12),
        field("action", DataType::Utf8, true, 13),
        field("log_status", DataType::Utf8, true, 14),
        field("vpc_id", DataType::Utf8, true, 15),
        field("subnet_id", DataType::Utf8, true, 16),
        field("instance_id", DataType::Utf8, true, 17),
        field("tcp_flags", DataType::Int32, true, 18),
        field("type", DataType::Utf8, true, 19),
        field("pkt_srcaddr", DataType::Utf8, true, 20),
        field("pkt_dstaddr", DataType::Utf8, true, 21),
        field("aws_region", DataType::Utf8, true, 22),
        field("az_id", DataType::Utf8, true, 23),
        field("sublocation_type", DataType::Utf8, true, 24),
        field("sublocation_id", DataType::Utf8, true, 25),
        field("pkt_src_aws_service", DataType::Utf8, true, 26),
        field("pkt_dst_aws_service", DataType::Utf8, true, 27),
        field("flow_direction", DataType::Utf8, true, 28),
        field("traffic_path", DataType::Int32, true, 29),
        field("reject_reason", DataType::Utf8, true, 30),
        field("_floe_source_key", DataType::Utf8, false, 31),
        field("_floe_ingested_at", timestamp(), false, 32),
        field("_floe_extra", DataType::Utf8, true, 33),
    ]))
}

/// Arrow schema of the `alb` table, with its Iceberg ids as in `cloudtrail_schema`. A row is a request to an
/// Application Load Balancer. After `event_time`, the columns have the order of the fields of a line.
pub fn alb_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        field("event_time", timestamp(), false, 1),
        field("type", DataType::Utf8, true, 2),
        field("elb", DataType::Utf8, true, 3),
        field("client_ip", DataType::Utf8, true, 4),
        field("client_port", DataType::Int32, true, 5),
        field("target_ip", DataType::Utf8, true, 6),
        field("target_port", DataType::Int32, true, 7),
        field("request_processing_time", DataType::Float64, true, 8),
        field("target_processing_time", DataType::Float64, true, 9),
        field("response_processing_time", DataType::Float64, true, 10),
        field("elb_status_code", DataType::Int32, true, 11),
        field("target_status_code", DataType::Int32, true, 12),
        field("received_bytes", DataType::Int64, true, 13),
        field("sent_bytes", DataType::Int64, true, 14),
        field("request_line", DataType::Utf8, true, 15),
        field("user_agent", DataType::Utf8, true, 16),
        field("ssl_cipher", DataType::Utf8, true, 17),
        field("ssl_protocol", DataType::Utf8, true, 18),
        field("target_group_arn", DataType::Utf8, true, 19),
        field("trace_id", DataType::Utf8, true, 20),
        field("domain_name", DataType::Utf8, true, 21),
        field("chosen_cert_arn", DataType::Utf8, true, 22),
        field("matched_rule_priority", DataType::Int32, true, 23),
        field("request_creation_time", timestamp(), true, 24),
        field("actions_executed", DataType::Utf8, true, 25),
        field("redirect_url", DataType::Utf8, true, 26),
        field("error_reason", DataType::Utf8, true, 27),
        field("target_port_list", DataType::Utf8, true, 28),
        field("target_status_code_list", DataType::Utf8, true, 29),
        field("classification", DataType::Utf8, true, 30),
        field("classification_reason", DataType::Utf8, true, 31),
        field("conn_trace_id", DataType::Utf8, true, 32),
        field("transformed_host", DataType::Utf8, true, 33),
        field("transformed_uri", DataType::Utf8, true, 34),
        field("request_transform_status", DataType::Utf8, true, 35),
        field("ip_address", DataType::Utf8, true, 36),
        field("target_error_code", DataType::Utf8, true, 37),
        field("elb_error_code", DataType::Utf8, true, 38),
        field("_floe_source_key", DataType::Utf8, false, 39),
        field("_floe_ingested_at", timestamp(), false, 40),
        field("_floe_extra", DataType::Utf8, true, 41),
    ]))
}

/// Arrow schema of the `waf` table, with its Iceberg ids as in `cloudtrail_schema`. A row is a request that a
/// web ACL looked at.
pub fn waf_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        field("event_time", timestamp(), false, 1),
        field("action", DataType::Utf8, true, 2),
        field("web_acl_id", DataType::Utf8, true, 3),
        field("terminating_rule_id", DataType::Utf8, true, 4),
        field("terminating_rule_type", DataType::Utf8, true, 5),
        field("client_ip", DataType::Utf8, true, 6),
        field("country", DataType::Utf8, true, 7),
        field("http_method", DataType::Utf8, true, 8),
        field("uri", DataType::Utf8, true, 9),
        field("args", DataType::Utf8, true, 10),
        field("http_version", DataType::Utf8, true, 11),
        field("request_id", DataType::Utf8, true, 12),
        field("headers", DataType::Utf8, true, 13),
        field("http_source_name", DataType::Utf8, true, 14),
        field("http_source_id", DataType::Utf8, true, 15),
        field("response_code_sent", DataType::Int32, true, 16),
        field("labels", DataType::Utf8, true, 17),
        field("rule_group_list", DataType::Utf8, true, 18),
        field("rate_based_rule_list", DataType::Utf8, true, 19),
        field("non_terminating_matching_rules", DataType::Utf8, true, 20),
        field("terminating_rule_match_details", DataType::Utf8, true, 21),
        field("ja3_fingerprint", DataType::Utf8, true, 22),
        field("ja4_fingerprint", DataType::Utf8, true, 23),
        field("format_version", DataType::Int32, true, 24),
        field("_floe_source_key", DataType::Utf8, false, 25),
        field("_floe_ingested_at", timestamp(), false, 26),
        field("_floe_extra", DataType::Utf8, true, 27),
    ]))
}

/// Arrow schema of the `s3access` table, with its Iceberg ids as in `cloudtrail_schema`. A row is a request to
/// a bucket. After `event_time`, the columns have the order of the fields of a line.
pub fn s3access_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        field("event_time", timestamp(), false, 1),
        field("bucket_owner", DataType::Utf8, true, 2),
        field("bucket", DataType::Utf8, true, 3),
        field("remote_ip", DataType::Utf8, true, 4),
        field("requester", DataType::Utf8, true, 5),
        field("request_id", DataType::Utf8, true, 6),
        field("operation", DataType::Utf8, true, 7),
        field("key", DataType::Utf8, true, 8),
        field("request_uri", DataType::Utf8, true, 9),
        field("http_status", DataType::Int32, true, 10),
        field("error_code", DataType::Utf8, true, 11),
        field("bytes_sent", DataType::Int64, true, 12),
        field("object_size", DataType::Int64, true, 13),
        field("total_time", DataType::Int64, true, 14),
        field("turn_around_time", DataType::Int64, true, 15),
        field("referer", DataType::Utf8, true, 16),
        field("user_agent", DataType::Utf8, true, 17),
        field("version_id", DataType::Utf8, true, 18),
        field("host_id", DataType::Utf8, true, 19),
        field("signature_version", DataType::Utf8, true, 20),
        field("cipher_suite", DataType::Utf8, true, 21),
        field("authentication_type", DataType::Utf8, true, 22),
        field("host_header", DataType::Utf8, true, 23),
        field("tls_version", DataType::Utf8, true, 24),
        field("access_point_arn", DataType::Utf8, true, 25),
        field("acl_required", DataType::Utf8, true, 26),
        field("source_region", DataType::Utf8, true, 27),
        field("_floe_source_key", DataType::Utf8, false, 28),
        field("_floe_ingested_at", timestamp(), false, 29),
        field("_floe_extra", DataType::Utf8, true, 30),
    ]))
}

/// Arrow schema of the `dns` table, with its Iceberg ids as in `cloudtrail_schema`. A row is a DNS query that
/// a VPC made to the Route 53 Resolver.
pub fn dns_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        field("event_time", timestamp(), false, 1),
        field("version", DataType::Utf8, true, 2),
        field("account_id", DataType::Utf8, true, 3),
        field("aws_region", DataType::Utf8, true, 4),
        field("vpc_id", DataType::Utf8, true, 5),
        field("instance_id", DataType::Utf8, true, 6),
        field("query_name", DataType::Utf8, true, 7),
        field("query_type", DataType::Utf8, true, 8),
        field("query_class", DataType::Utf8, true, 9),
        field("rcode", DataType::Utf8, true, 10),
        field("answers", DataType::Utf8, true, 11),
        field("srcaddr", DataType::Utf8, true, 12),
        field("srcport", DataType::Int32, true, 13),
        field("transport", DataType::Utf8, true, 14),
        field("srcids", DataType::Utf8, true, 15),
        field("firewall_rule_action", DataType::Utf8, true, 16),
        field("firewall_rule_group_id", DataType::Utf8, true, 17),
        field("firewall_domain_list_id", DataType::Utf8, true, 18),
        field("_floe_source_key", DataType::Utf8, false, 19),
        field("_floe_ingested_at", timestamp(), false, 20),
        field("_floe_extra", DataType::Utf8, true, 21),
    ]))
}
