//! The floe-cloudtrail Arrow schema must convert to the Iceberg table schema keeping every field id.

use std::collections::BTreeSet;

use arrow_schema::{DataType, Field};
use floe::Source;
use iceberg::spec::{PrimitiveType, Type};

const FIELD_ID: &str = "PARQUET:field_id";

fn collect_arrow_ids(field: &Field, out: &mut Vec<i32>) {
    let id = field
        .metadata()
        .get(FIELD_ID)
        .expect("arrow field without PARQUET:field_id");
    out.push(id.parse().unwrap());
    match field.data_type() {
        DataType::Struct(children) => children.iter().for_each(|c| collect_arrow_ids(c, out)),
        DataType::List(element) => collect_arrow_ids(element, out),
        other => assert!(
            !matches!(other, DataType::Map(..)),
            "map not expected in cloudtrail schema"
        ),
    }
}

fn collect_iceberg_ids(fields: &[iceberg::spec::NestedFieldRef], out: &mut Vec<i32>) {
    for f in fields {
        out.push(f.id);
        match f.field_type.as_ref() {
            Type::Struct(s) => collect_iceberg_ids(s.fields(), out),
            Type::List(l) => collect_iceberg_ids(std::slice::from_ref(&l.element_field), out),
            Type::Map(_) => panic!("map not expected in cloudtrail schema"),
            _ => {}
        }
    }
}

#[test]
fn arrow_to_iceberg_keeps_every_field_id() {
    keeps_every_field_id(Source::CloudTrail, 26);
    keeps_every_field_id(Source::GuardDuty, 22);
    keeps_every_field_id(Source::VpcFlow, 32);
    keeps_every_field_id(Source::Alb, 40);
    keeps_every_field_id(Source::Waf, 26);
    keeps_every_field_id(Source::Dns, 20);
    keeps_every_field_id(Source::S3Access, 29);
}

fn keeps_every_field_id(source: Source, more_than: usize) {
    let arrow = source.schema();
    let schema = iceberg::arrow::arrow_schema_to_schema(&arrow).expect("conversion must succeed");

    let mut arrow_ids = Vec::new();
    arrow
        .fields()
        .iter()
        .for_each(|f| collect_arrow_ids(f, &mut arrow_ids));
    let mut iceberg_ids = Vec::new();
    collect_iceberg_ids(schema.as_struct().fields(), &mut iceberg_ids);

    // Field ids are unique and the Iceberg side has exactly the same set (nested and list element included).
    let arrow_set: BTreeSet<i32> = arrow_ids.iter().copied().collect();
    let iceberg_set: BTreeSet<i32> = iceberg_ids.iter().copied().collect();
    assert_eq!(
        arrow_set.len(),
        arrow_ids.len(),
        "duplicate arrow field ids"
    );
    assert_eq!(
        iceberg_set.len(),
        iceberg_ids.len(),
        "duplicate iceberg field ids"
    );
    assert_eq!(arrow_set, iceberg_set);
    assert!(
        arrow_set.len() > more_than,
        "nested ids must be counted too, got {}",
        arrow_set.len()
    );
}

#[test]
fn required_fields_and_event_time_type() {
    required_fields(Source::CloudTrail, "event_id");
    required_fields(Source::GuardDuty, "id");
    for source in [
        Source::VpcFlow,
        Source::Alb,
        Source::Waf,
        Source::Dns,
        Source::S3Access,
    ] {
        required_fields(source, "_floe_source_key");
    }
}

fn required_fields(source: Source, id: &str) {
    let schema = iceberg::arrow::arrow_schema_to_schema(&source.schema()).unwrap();

    let event_id = schema.field_by_name(id).expect("id present");
    assert!(event_id.required, "{id} must be required");
    let event_time = schema
        .field_by_name("event_time")
        .expect("event_time present");
    assert!(event_time.required, "event_time must be required");
    assert_eq!(
        event_time.field_type.as_ref(),
        &Type::Primitive(PrimitiveType::Timestamp),
        "event_time must be timestamp without tz"
    );
}
