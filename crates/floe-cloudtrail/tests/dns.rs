mod common;

use common::{ctx, value};
use floe_cloudtrail::Source;

/// As the Resolver writes them, with other names and ids. The firewall fields are from the documentation.
const FILE: &str = r#"{"version":"1.100000","account_id":"123456789012","region":"us-east-2","vpc_id":"vpc-1","query_timestamp":"2026-12-30T18:46:21Z","query_name":"www.example.com.","query_type":"A","query_class":"IN","rcode":"NOERROR","answers":[{"Rdata":"example.net.","Type":"CNAME","Class":"IN"},{"Rdata":"192.0.2.7","Type":"A","Class":"IN"}],"srcaddr":"172.31.31.198","srcport":"42224","transport":"UDP","srcids":{"instance":"i-1"}}
{"version":"1.100000","account_id":"123456789012","region":"us-east-2","vpc_id":"vpc-1","query_timestamp":"2026-12-31T00:00:00Z","query_name":"bad.example.com.","query_type":"A","query_class":"IN","rcode":"NXDOMAIN","answers":[],"srcaddr":"172.31.31.198","srcport":"x","transport":"UDP","srcids":{"resolver_endpoint":"rslvr-in-1"},"firewall_rule_action":"BLOCK","firewall_rule_group_id":"rslvr-frg-1","firewall_domain_list_id":"rslvr-fdl-1","additional_properties":{"is_delayed":true}}
"#;

#[test]
fn a_query_fills_its_columns_and_loses_nothing() {
    let batch = Source::Dns.parse(FILE.as_bytes(), &ctx()).unwrap();
    assert_eq!(batch.num_rows(), 2);
    for (column, expected) in [
        ("event_time", "1798656381000000"),
        ("version", "1.100000"),
        ("account_id", "123456789012"),
        ("aws_region", "us-east-2"),
        ("vpc_id", "vpc-1"),
        ("instance_id", "i-1"),
        ("query_name", "www.example.com."),
        ("query_type", "A"),
        ("query_class", "IN"),
        ("rcode", "NOERROR"),
        (
            "answers",
            r#"[{"Rdata":"example.net.","Type":"CNAME","Class":"IN"},{"Rdata":"192.0.2.7","Type":"A","Class":"IN"}]"#,
        ),
        ("srcaddr", "172.31.31.198"),
        ("srcport", "42224"),
        ("transport", "UDP"),
        ("srcids", r#"{"instance":"i-1"}"#),
    ] {
        assert_eq!(
            value(&batch, column, 0).as_deref(),
            Some(expected),
            "{column}"
        );
    }
    assert_eq!(value(&batch, "_floe_extra", 0), None);
    for (column, expected) in [
        ("instance_id", None),
        ("srcport", None),
        ("firewall_rule_action", Some("BLOCK")),
        ("firewall_rule_group_id", Some("rslvr-frg-1")),
        ("firewall_domain_list_id", Some("rslvr-fdl-1")),
        (
            "_floe_extra",
            Some(r#"{"additional_properties":{"is_delayed":true},"srcport":"x"}"#),
        ),
    ] {
        assert_eq!(value(&batch, column, 1).as_deref(), expected, "{column}");
    }
}

#[test]
fn a_part_per_day_and_an_error_without_a_time() {
    let parts = Source::Dns.parse_by_day(FILE.as_bytes(), &ctx()).unwrap();
    assert_eq!(parts.len(), 2);
    assert!(Source::Dns.parse_by_day(b"", &ctx()).unwrap().is_empty());
    let error = Source::Dns
        .parse(b"{\"rcode\":\"NOERROR\"}", &ctx())
        .unwrap_err();
    assert!(error.to_string().contains("query_timestamp"), "{error}");
}
