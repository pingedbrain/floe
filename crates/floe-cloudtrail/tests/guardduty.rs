use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array, RecordBatch};
use floe_cloudtrail::{CoreError, RowContext, Source};

const REAL: &[u8] = include_bytes!("fixtures/guardduty_findings.jsonl");

fn parse(json: &[u8]) -> Result<RecordBatch, CoreError> {
    let ctx = RowContext {
        source_key: "k".into(),
        ingested_at_us: 7,
    };
    Source::GuardDuty.parse(json, &ctx)
}

fn text<'a>(batch: &'a RecordBatch, column: &str, row: usize) -> Option<&'a str> {
    let values = batch.column_by_name(column).unwrap().as_string::<i32>();
    values.is_valid(row).then(|| values.value(row))
}

fn micros(batch: &RecordBatch, column: &str, row: usize) -> Option<i64> {
    let values = batch.column_by_name(column).unwrap();
    let values = values.as_primitive::<TimestampMicrosecondType>();
    values.is_valid(row).then(|| values.value(row))
}

/// The shape that GuardDuty exported to S3 in AWS, with other ids.
#[test]
fn an_exported_file_gives_a_row_per_finding() {
    let batch = parse(REAL).unwrap();
    assert_eq!(batch.num_rows(), 2);
    let lines: Vec<serde_json::Value> = std::str::from_utf8(REAL)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    for (row, line) in lines.iter().enumerate() {
        for (column, key) in [
            ("id", "id"),
            ("type", "type"),
            ("title", "title"),
            ("description", "description"),
            ("account_id", "accountId"),
            ("aws_region", "region"),
            ("aws_partition", "partition"),
            ("arn", "arn"),
            ("schema_version", "schemaVersion"),
        ] {
            assert_eq!(text(&batch, column, row), line[key].as_str(), "{column}");
        }
        let severity = batch.column_by_name("severity").unwrap();
        let severity = severity.as_primitive::<Float64Type>().value(row);
        assert_eq!(Some(severity), line["severity"].as_f64());
        let count = batch.column_by_name("finding_count").unwrap();
        assert_eq!(count.as_primitive::<Int64Type>().value(row), 1);
        assert_eq!(
            text(&batch, "resource_type", row),
            line["resource"]["resourceType"].as_str()
        );
        assert_eq!(
            text(&batch, "action_type", row),
            line["service"]["action"]["actionType"].as_str()
        );
        for column in ["event_time", "created_at", "first_seen", "last_seen"] {
            assert!(micros(&batch, column, row).is_some(), "{column}");
        }
        for column in ["resource", "service"] {
            let stored: serde_json::Value =
                serde_json::from_str(text(&batch, column, row).unwrap()).unwrap();
            assert_eq!(stored, line[column]);
        }
        assert_eq!(text(&batch, "_floe_extra", row), None, "all has a column");
        assert_eq!(text(&batch, "_floe_source_key", row), Some("k"));
        assert_eq!(micros(&batch, "_floe_ingested_at", row), Some(7));
    }
}

/// `updatedAt`, not `createdAt`: an export of an old finding goes to the day of its update.
#[test]
fn findings_go_to_the_day_of_their_last_update() {
    let json = br#"{"id":"a","createdAt":"2026-12-01T00:00:00.000Z","updatedAt":"2026-12-28T00:00:00.000Z"}
{"id":"b","updatedAt":"2026-12-27T23:59:59.999Z"}

{"id":"c","updatedAt":"2026-12-28T10:00:00Z"}"#;
    let ctx = RowContext {
        source_key: "k".into(),
        ingested_at_us: 0,
    };
    let days = Source::GuardDuty.parse_by_day(json, &ctx).unwrap();
    let ids: Vec<(i32, Vec<Option<&str>>)> = days
        .iter()
        .map(|(day, b)| (*day, (0..b.num_rows()).map(|r| text(b, "id", r)).collect()))
        .collect();
    assert_eq!(
        ids,
        [
            (20814, vec![Some("b")]),
            (20815, vec![Some("a"), Some("c")])
        ]
    );
}

#[test]
fn what_has_no_column_stays_in_extra() {
    let json = br#"{"id":"a","updatedAt":"2026-12-28T00:00:00Z","createdAt":"yesterday","associatedAttackSequenceArn":"arn:x","new":{"b": 1}}"#;
    let batch = parse(json).unwrap();
    assert_eq!(
        text(&batch, "_floe_extra", 0),
        Some(r#"{"associatedAttackSequenceArn":"arn:x","createdAt":"yesterday","new":{"b": 1}}"#)
    );
    assert_eq!(micros(&batch, "created_at", 0), None);
}

/// The columns copied from inside `service` are a convenience: a shape that AWS changes gives NULL
/// there and the original stays whole in `service`.
#[test]
fn an_unexpected_service_does_not_stop_the_file() {
    let json = br#"{"id":"a","updatedAt":"2026-12-28T00:00:00Z","service":{"count":"many"},"resource":null}"#;
    let batch = parse(json).unwrap();
    assert!(batch.column_by_name("finding_count").unwrap().is_null(0));
    assert_eq!(text(&batch, "service", 0), Some(r#"{"count":"many"}"#));
    assert_eq!(text(&batch, "resource", 0), None);
}

#[test]
fn a_file_that_cannot_be_read_whole_is_an_error() {
    for (json, says) in [
        (
            &br#"{"updatedAt":"2026-12-28T00:00:00Z"}"#[..],
            "id missing",
        ),
        (br#"{"id":"a"}"#, "updatedAt missing"),
        (br#"{"id":"a","updatedAt":"now"}"#, "is not a date"),
        (
            br#"{"id":"a","updatedAt":"2026-12-28T00:00:00Z"}{"id":"#,
            "EOF",
        ),
        (br#"{"Records":[]}"#, "missing"),
    ] {
        let err = parse(json).unwrap_err().to_string();
        assert!(err.contains(says), "{err}");
    }
    assert_eq!(parse(b"").unwrap().num_rows(), 0);
}

#[test]
fn sources_are_named_as_in_the_settings() {
    assert_eq!("cloudtrail".parse(), Ok(Source::CloudTrail));
    assert_eq!("guardduty".parse(), Ok(Source::GuardDuty));
    assert!("GuardDuty".parse::<Source>().is_err());
    assert_eq!(Source::default(), Source::CloudTrail);
}
