mod common;

use arrow_array::RecordBatch;
use common::{ctx, value};
use floe_cloudtrail::{CoreError, Source};

/// The HTTP example of the AWS documentation, with the three fields that AWS added after writing it.
const HTTP: &str = r#"http 2018-07-02T22:23:00.186641Z app/my-loadbalancer/50dc6c495c0c9188 192.168.131.39:2817 10.0.0.1:80 0.000 0.001 0.000 200 200 34 366 "GET http://www.example.com:80/ HTTP/1.1" "curl/7.46.0" - - arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/my-targets/73e2d6bc24d8a067 "Root=1-58337262-36d228ad5d99923122bbe354" "-" "-" 0 2018-07-02T22:22:48.364000Z "forward" "-" "-" "10.0.0.1:80" "200" "-" "-" TID_1234abcd5678ef90 "-" "-" "-" 10.0.0.9 - 0x8"#;

fn parse(file: &str) -> Result<RecordBatch, CoreError> {
    Source::Alb.parse(file.as_bytes(), &ctx())
}

fn row(line: &str) -> RecordBatch {
    let batch = parse(line).unwrap();
    assert_eq!(batch.num_rows(), 1);
    batch
}

#[test]
fn the_documented_line_fills_its_columns() {
    let batch = row(HTTP);
    let expected = [
        ("event_time", "1530570180186641"),
        ("type", "http"),
        ("elb", "app/my-loadbalancer/50dc6c495c0c9188"),
        ("client_ip", "192.168.131.39"),
        ("client_port", "2817"),
        ("target_ip", "10.0.0.1"),
        ("target_port", "80"),
        ("request_processing_time", "0"),
        ("target_processing_time", "0.001"),
        ("response_processing_time", "0"),
        ("elb_status_code", "200"),
        ("target_status_code", "200"),
        ("received_bytes", "34"),
        ("sent_bytes", "366"),
        ("request_line", "GET http://www.example.com:80/ HTTP/1.1"),
        ("user_agent", "curl/7.46.0"),
        (
            "target_group_arn",
            "arn:aws:elasticloadbalancing:us-east-2:123456789012:targetgroup/my-targets/73e2d6bc24d8a067",
        ),
        ("trace_id", "Root=1-58337262-36d228ad5d99923122bbe354"),
        ("matched_rule_priority", "0"),
        ("request_creation_time", "1530570168364000"),
        ("actions_executed", "forward"),
        ("target_port_list", "10.0.0.1:80"),
        ("target_status_code_list", "200"),
        ("conn_trace_id", "TID_1234abcd5678ef90"),
        ("ip_address", "10.0.0.9"),
        ("elb_error_code", "0x8"),
        ("_floe_source_key", "k"),
        ("_floe_ingested_at", "7"),
    ];
    // Every other column is NULL: its value is a `-`.
    for field in batch.schema().fields() {
        let expected = expected.iter().find(|(name, _)| name == field.name());
        assert_eq!(
            value(&batch, field.name(), 0).as_deref(),
            expected.map(|(_, value)| *value),
            "{}",
            field.name()
        );
    }
}

#[test]
fn addresses_without_a_port_and_ipv6() {
    let line = HTTP
        .replace("192.168.131.39:2817", "[2001:db8::1]:443")
        .replace(" 10.0.0.1:80 0.000", " - -1");
    let batch = row(&line);
    assert_eq!(value(&batch, "client_ip", 0).unwrap(), "2001:db8::1");
    assert_eq!(value(&batch, "client_port", 0).unwrap(), "443");
    assert_eq!(value(&batch, "target_ip", 0), None);
    assert_eq!(value(&batch, "target_port", 0), None);
    assert_eq!(value(&batch, "request_processing_time", 0).unwrap(), "-1");
}

#[test]
fn a_shorter_line_has_nulls_and_a_longer_one_keeps_the_new_fields() {
    // As it was before AWS added `conn_trace_id`.
    let old = &HTTP[..HTTP.find(" TID_").unwrap()];
    let batch = row(old);
    assert_eq!(value(&batch, "target_status_code_list", 0).unwrap(), "200");
    assert_eq!(value(&batch, "conn_trace_id", 0), None);
    assert_eq!(value(&batch, "_floe_extra", 0), None);

    let new = format!(r#"{HTTP} - "a b" c"#);
    let batch = row(&new);
    assert_eq!(
        value(&batch, "_floe_extra", 0).unwrap(),
        r#"{"field_38":"a b","field_39":"c"}"#
    );
}

#[test]
fn a_client_cannot_stop_a_file_nor_hide_its_request() {
    let hostile = [
        r#"a" "b"#,
        r#"" - - - "#,
        r#"" "-" "-"#,
        r#"half " quote"#,
        r#"\"#,
        r#"" ""#,
    ];
    for agent in hostile {
        let line = HTTP.replace("curl/7.46.0", agent);
        let batch = parse(&format!("{HTTP}\n{line}\n{HTTP}\n")).unwrap();
        assert_eq!(batch.num_rows(), 3, "{agent}");
        assert_eq!(value(&batch, "client_ip", 1).unwrap(), "192.168.131.39");
        assert_eq!(value(&batch, "sent_bytes", 1).unwrap(), "366");
        let all: String = batch
            .schema()
            .fields()
            .iter()
            .filter_map(|f| value(&batch, f.name(), 1))
            .collect();
        assert!(all.contains("GET http://www.example.com:80/"), "{agent}");
        assert_eq!(value(&batch, "user_agent", 2).unwrap(), "curl/7.46.0");
    }
    // Quotes that move the fields: the line is in extra as it came.
    let line = HTTP.replace("curl/7.46.0", hostile[0]);
    let extra = value(&row(&line), "_floe_extra", 0).unwrap();
    let extra: serde_json::Value = serde_json::from_str(&extra).unwrap();
    assert_eq!(extra["line"], line.as_str());

    let mut bytes = HTTP.replace("curl/7.46.0", "caf#").into_bytes();
    let at = bytes.iter().position(|b| *b == b'#').unwrap();
    bytes[at] = 0xe9;
    let batch = Source::Alb.parse(&bytes, &ctx()).unwrap();
    assert_eq!(value(&batch, "user_agent", 0).unwrap(), "caf\u{fffd}");
}

#[test]
fn a_value_that_the_column_cannot_hold_is_in_extra() {
    let batch = row(&HTTP.replace(" 34 366 ", " 34x 366 "));
    assert_eq!(value(&batch, "received_bytes", 0), None);
    assert_eq!(
        value(&batch, "_floe_extra", 0).unwrap(),
        r#"{"received_bytes":"34x"}"#
    );
}

#[test]
fn a_part_per_day_and_nothing_for_an_empty_file() {
    let next = HTTP.replace("2018-07-02T22:23", "2018-07-03T00:00");
    let parts = Source::Alb.parse_by_day(format!("{next}\n{HTTP}\n{next}\n").as_bytes(), &ctx());
    let rows: Vec<_> = parts.unwrap().iter().map(|(_, b)| b.num_rows()).collect();
    assert_eq!(rows, [1, 2]);
    assert!(Source::Alb.parse_by_day(b"", &ctx()).unwrap().is_empty());
}

#[test]
fn a_file_that_is_not_an_access_log_is_refused() {
    let short = &HTTP[..HTTP.find(" \"GET").unwrap()];
    for (line, why) in [
        ("hello", "line 2: `time` is not a date"),
        (short, "line 2: it ends before the request"),
    ] {
        let error = parse(&format!("{HTTP}\n{line}\n")).unwrap_err().to_string();
        assert!(error.contains(why), "{error}");
    }
}
