use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array, RecordBatch};
use floe_cloudtrail::{CoreError, RowContext, Source};

/// The default format, with the example records of the AWS documentation.
const DEFAULT: &str = "\
version account-id interface-id srcaddr dstaddr srcport dstport protocol packets bytes start end action log-status
2 123456789010 eni-1235b8ca123456789 172.31.16.139 172.31.16.21 20641 22 6 20 4249 1418530010 1418530070 ACCEPT OK
2 123456789010 eni-1235b8ca123456789 - - - - - - - 1431280876 1431280934 - NODATA
";

fn ctx() -> RowContext {
    RowContext {
        source_key: "k".into(),
        ingested_at_us: 7,
    }
}

fn parse(file: &str) -> Result<RecordBatch, CoreError> {
    Source::VpcFlow.parse(file.as_bytes(), &ctx())
}

/// Any column as text, None for NULL.
fn value(batch: &RecordBatch, column: &str, row: usize) -> Option<String> {
    let values = batch.column_by_name(column).unwrap();
    if values.is_null(row) {
        return None;
    }
    use arrow_schema::DataType::*;
    Some(match values.data_type() {
        Int32 => values.as_primitive::<Int32Type>().value(row).to_string(),
        Int64 => values.as_primitive::<Int64Type>().value(row).to_string(),
        Timestamp(..) => values
            .as_primitive::<TimestampMicrosecondType>()
            .value(row)
            .to_string(),
        _ => values.as_string::<i32>().value(row).to_string(),
    })
}

#[test]
fn the_default_format_fills_its_columns() {
    let batch = parse(DEFAULT).unwrap();
    assert_eq!(batch.num_rows(), 2);
    for (column, expected) in [
        ("event_time", "1418530010000000"),
        ("end_time", "1418530070000000"),
        ("version", "2"),
        ("account_id", "123456789010"),
        ("interface_id", "eni-1235b8ca123456789"),
        ("srcaddr", "172.31.16.139"),
        ("dstaddr", "172.31.16.21"),
        ("srcport", "20641"),
        ("dstport", "22"),
        ("protocol", "6"),
        ("packets", "20"),
        ("bytes", "4249"),
        ("action", "ACCEPT"),
        ("log_status", "OK"),
        ("_floe_source_key", "k"),
        ("_floe_ingested_at", "7"),
    ] {
        assert_eq!(
            value(&batch, column, 0).as_deref(),
            Some(expected),
            "{column}"
        );
    }
    assert_eq!(
        value(&batch, "vpc_id", 0),
        None,
        "the format does not have it"
    );
    assert_eq!(value(&batch, "_floe_extra", 0), None);
}

#[test]
fn a_dash_is_null() {
    let batch = parse(DEFAULT).unwrap();
    for column in ["srcaddr", "srcport", "bytes", "action", "_floe_extra"] {
        assert_eq!(value(&batch, column, 1), None, "{column}");
    }
    assert_eq!(value(&batch, "log_status", 1).as_deref(), Some("NODATA"));
}

#[test]
fn a_custom_format_can_have_any_order() {
    let batch = parse("end dstport region start vpc-id\n20 443 us-east-1 10 vpc-1\n").unwrap();
    let row = ["event_time", "end_time", "dstport", "aws_region", "vpc_id"]
        .map(|c| value(&batch, c, 0).unwrap());
    assert_eq!(row, ["10000000", "20000000", "443", "us-east-1", "vpc-1"]);
}

#[test]
fn what_has_no_column_goes_to_extra() {
    let file = "start ecs-service-name new-field srcport bytes\n\
                10 web%20\"1\" - 99999999999 5\n\
                11 - - 80 -\n";
    let batch = parse(file).unwrap();
    // A port that is not one is not lost: NULL in its column, as it came in extra.
    assert_eq!(value(&batch, "srcport", 0), None);
    assert_eq!(value(&batch, "bytes", 0).as_deref(), Some("5"));
    assert_eq!(
        value(&batch, "_floe_extra", 0).as_deref(),
        Some(r#"{"ecs-service-name":"web%20\"1\"","srcport":"99999999999"}"#)
    );
    assert_eq!(value(&batch, "_floe_extra", 1), None);
}

#[test]
fn a_file_across_midnight_gives_a_part_per_day() {
    let file = "start srcport\n86401 3\n86399 1\n86400 2\n";
    let parts = Source::VpcFlow
        .parse_by_day(file.as_bytes(), &ctx())
        .unwrap();
    let parts: Vec<_> = parts
        .iter()
        .map(|(day, b)| (*day, b.num_rows(), value(b, "srcport", 0).unwrap()))
        .collect();
    assert_eq!(parts, [(0, 1, "1".into()), (1, 2, "3".into())]);
}

#[test]
fn a_file_without_records_has_no_rows() {
    for file in ["", "start end\n"] {
        assert_eq!(parse(file).unwrap().num_rows(), 0);
        let parts = Source::VpcFlow.parse_by_day(file.as_bytes(), &ctx());
        assert!(parts.unwrap().is_empty());
    }
}

#[test]
fn a_bad_file_is_refused_whole_and_says_why() {
    for (file, why) in [
        ("srcaddr end\n1.1.1.1 5\n", "no `start` field"),
        ("start end\n5 6\n5\n", "line 3 has 1 values"),
        ("start end\n5 6 7\n", "line 2 has 3 values"),
        ("start end\n- 6\n", "line 2: `start` is not a time"),
        (
            "start end\n9223372036854775807 6\n",
            "`start` is not a time",
        ),
    ] {
        let error = parse(file).unwrap_err().to_string();
        assert!(error.contains(why), "{error}");
    }
    let binary = Source::VpcFlow.parse(&[0xff, 0xfe], &ctx()).unwrap_err();
    assert!(binary.to_string().contains("not text"));
}

/// Files that a flow log wrote in AWS, with other ids and addresses. `FLOE_FLOW_LOGS` can name more.
#[test]
fn every_value_of_a_real_file_is_in_its_row() {
    let mut files = vec![include_str!("fixtures/vpc_flow_log.log").to_string()];
    for path in std::env::var("FLOE_FLOW_LOGS")
        .iter()
        .flat_map(|p| p.split(','))
    {
        files.push(std::fs::read_to_string(path).unwrap());
    }
    for file in files {
        let batch = parse(&file).unwrap();
        let mut lines = file.lines();
        let names: Vec<&str> = lines.next().unwrap().split(' ').collect();
        assert_eq!(batch.num_rows(), file.lines().count() - 1);
        for (row, line) in lines.enumerate() {
            let extra = value(&batch, "_floe_extra", row).unwrap_or("{}".into());
            let extra: serde_json::Value = serde_json::from_str(&extra).unwrap();
            for (name, original) in names.iter().zip(line.split(' ')) {
                let (column, zeros) = match *name {
                    "start" => ("event_time".to_string(), "000000"),
                    "end" => ("end_time".to_string(), "000000"),
                    "region" => ("aws_region".to_string(), ""),
                    other => (other.replace('-', "_"), ""),
                };
                let found = match batch.column_by_name(&column) {
                    Some(_) => value(&batch, &column, row),
                    None => extra[*name].as_str().map(str::to_string),
                };
                let expected = (original != "-").then(|| format!("{original}{zeros}"));
                assert_eq!(found, expected, "row {row}, {name}");
            }
        }
    }
}
