mod common;

use arrow_array::RecordBatch;
use common::{ctx, value};
use floe_cloudtrail::{CoreError, Source};

/// Examples of the AWS documentation.
const PUT: &str = r#"79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be amzn-s3-demo-bucket1 [06/Feb/2019:00:01:57 +0000] 192.0.2.3 79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be DD6CC733AEXAMPLE REST.PUT.OBJECT s3-dg.pdf "PUT /amzn-s3-demo-bucket1/s3-dg.pdf HTTP/1.1" 200 - - 4406583 41754 28 "-" "S3Console/0.4" - 10S62Zv81kBW7BB6SX4XJ48o6kpcl6LPwEoizZQQxJd5qDSCTLX0TgS37kYUBKQW3+bPdrg1234= SigV4 ECDHE-RSA-AES128-SHA AuthHeader amzn-s3-demo-bucket1.s3.us-west-1.amazonaws.com TLSV1.2 - Yes us-east-1"#;
const CHECKSUM: &str = "7cd47ef2be amzn-s3-demo-bucket [06/Feb/2019:00:00:38 +0000] - 79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be e5042925-b524-4b3b-a869-f3881e78ff3a S3.COMPUTE.OBJECT.CHECKSUM example-object - - - - 1048576 - - - - - bPf7qjG4XwYdPgDQTl72GW/uotRhdPz2UryEyAFLDSRmKrakUkJCYLtAw6fdANcrsUYc1M/kIulXM1u5vZQT5g== - - - - - - - -";

fn parse(file: &str) -> Result<RecordBatch, CoreError> {
    Source::S3Access.parse(file.as_bytes(), &ctx())
}

#[test]
fn the_documented_lines_fill_their_columns() {
    let batch = parse(&format!("{PUT}\n{CHECKSUM}\n")).unwrap();
    let owner = "79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be";
    let expected = [
        ("event_time", "1549411317000000"),
        ("bucket_owner", owner),
        ("bucket", "amzn-s3-demo-bucket1"),
        ("remote_ip", "192.0.2.3"),
        ("requester", owner),
        ("request_id", "DD6CC733AEXAMPLE"),
        ("operation", "REST.PUT.OBJECT"),
        ("key", "s3-dg.pdf"),
        (
            "request_uri",
            "PUT /amzn-s3-demo-bucket1/s3-dg.pdf HTTP/1.1",
        ),
        ("http_status", "200"),
        ("object_size", "4406583"),
        ("total_time", "41754"),
        ("turn_around_time", "28"),
        ("user_agent", "S3Console/0.4"),
        (
            "host_id",
            "10S62Zv81kBW7BB6SX4XJ48o6kpcl6LPwEoizZQQxJd5qDSCTLX0TgS37kYUBKQW3+bPdrg1234=",
        ),
        ("signature_version", "SigV4"),
        ("cipher_suite", "ECDHE-RSA-AES128-SHA"),
        ("authentication_type", "AuthHeader"),
        (
            "host_header",
            "amzn-s3-demo-bucket1.s3.us-west-1.amazonaws.com",
        ),
        ("tls_version", "TLSV1.2"),
        ("acl_required", "Yes"),
        ("source_region", "us-east-1"),
        ("_floe_source_key", "k"),
        ("_floe_ingested_at", "7"),
    ];
    for field in batch.schema().fields() {
        let expected = expected.iter().find(|(name, _)| name == field.name());
        assert_eq!(
            value(&batch, field.name(), 0).as_deref(),
            expected.map(|(_, value)| *value),
            "{}",
            field.name()
        );
    }
    assert_eq!(
        value(&batch, "operation", 1).unwrap(),
        "S3.COMPUTE.OBJECT.CHECKSUM"
    );
    assert_eq!(value(&batch, "request_uri", 1), None);
    assert_eq!(value(&batch, "object_size", 1).unwrap(), "1048576");
    assert_eq!(value(&batch, "_floe_extra", 1), None);
}

#[test]
fn a_client_cannot_stop_a_file_nor_hide_its_request() {
    for agent in [
        r#"a" "b"#,
        r#"" "-" "-"#,
        r#"half " quote"#,
        r#"\"#,
        r#"" ""#,
    ] {
        let line = PUT.replace("S3Console/0.4", agent);
        let batch = parse(&format!("{PUT}\n{line}\n{PUT}\n")).unwrap();
        assert_eq!(batch.num_rows(), 3, "{agent}");
        assert_eq!(value(&batch, "remote_ip", 1).unwrap(), "192.0.2.3");
        assert_eq!(value(&batch, "key", 1).unwrap(), "s3-dg.pdf");
        assert_eq!(value(&batch, "source_region", 2).unwrap(), "us-east-1");
    }
    let line = PUT.replace("S3Console/0.4", r#"a" "b"#);
    let extra = value(&parse(&line).unwrap(), "_floe_extra", 0).unwrap();
    let extra: serde_json::Value = serde_json::from_str(&extra).unwrap();
    assert_eq!(extra["line"], line.as_str());
}

#[test]
fn new_fields_are_in_extra_by_their_position() {
    let batch = parse(&format!("{PUT} - new")).unwrap();
    // `source_region` is the 27th.
    assert_eq!(
        value(&batch, "_floe_extra", 0).unwrap(),
        r#"{"field_29":"new"}"#
    );
}

#[test]
fn a_file_that_is_not_an_access_log_is_refused() {
    for (line, why) in [
        ("hello", "line 2: it is not a server access log"),
        (
            "o b [yesterday] - - - - - -",
            "line 2: its time is not a date",
        ),
        (
            "o b [06/Feb/2019:00:01:57 +0000] - - -",
            "line 2: it ends before the request",
        ),
    ] {
        let error = parse(&format!("{PUT}\n{line}\n")).unwrap_err().to_string();
        assert!(error.contains(why), "{error}");
    }
    assert!(
        Source::S3Access
            .parse_by_day(b"", &ctx())
            .unwrap()
            .is_empty()
    );
}
