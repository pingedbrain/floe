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
