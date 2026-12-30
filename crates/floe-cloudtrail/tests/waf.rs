mod common;

use common::{ctx, value};
use floe_cloudtrail::Source;

/// Made up from the fields that the AWS documentation describes.
const BLOCKED: &str = r#"{"timestamp":1712236911743,"formatVersion":1,"webaclId":"arn:aws:wafv2:us-west-2:123456789012:regional/webacl/test/3c37","terminatingRuleId":"AWS-AWSManagedRulesCommonRuleSet","terminatingRuleType":"MANAGED_RULE_GROUP","action":"BLOCK","terminatingRuleMatchDetails":[],"httpSourceName":"ALB","httpSourceId":"123456789012-app/web/50dc","ruleGroupList":[{"ruleGroupId":"AWS#AWSManagedRulesCommonRuleSet","terminatingRule":{"ruleId":"SizeRestrictions_BODY","action":"BLOCK"}}],"rateBasedRuleList":[],"nonTerminatingMatchingRules":[],"requestHeadersInserted":null,"responseCodeSent":403,"httpRequest":{"clientIp":"203.0.113.7","country":"AR","headers":[{"name":"Host","value":"www.example.com"}],"uri":"/a\"b","args":"q=1","httpVersion":"HTTP/1.1","httpMethod":"POST","requestId":"1-5833","scheme":"https"},"labels":[{"name":"awswaf:x"}],"clientAsn":64500}"#;
const ALLOWED: &str =
    r#"{"timestamp":1712236800000,"action":"ALLOW","terminatingRuleId":"Default_Action"}"#;

#[test]
fn a_request_fills_its_columns_and_loses_nothing() {
    let file = format!("{BLOCKED}\n{ALLOWED}\n");
    let batch = Source::Waf.parse(file.as_bytes(), &ctx()).unwrap();
    assert_eq!(batch.num_rows(), 2);
    for (column, expected) in [
        ("event_time", "1712236911743000"),
        ("action", "BLOCK"),
        (
            "web_acl_id",
            "arn:aws:wafv2:us-west-2:123456789012:regional/webacl/test/3c37",
        ),
        ("terminating_rule_id", "AWS-AWSManagedRulesCommonRuleSet"),
        ("terminating_rule_type", "MANAGED_RULE_GROUP"),
        ("client_ip", "203.0.113.7"),
        ("country", "AR"),
        ("http_method", "POST"),
        ("uri", "/a\"b"),
        ("args", "q=1"),
        ("http_version", "HTTP/1.1"),
        ("request_id", "1-5833"),
        ("headers", r#"[{"name":"Host","value":"www.example.com"}]"#),
        ("http_source_name", "ALB"),
        ("http_source_id", "123456789012-app/web/50dc"),
        ("response_code_sent", "403"),
        ("labels", r#"[{"name":"awswaf:x"}]"#),
        (
            "rule_group_list",
            r#"[{"ruleGroupId":"AWS#AWSManagedRulesCommonRuleSet","terminatingRule":{"ruleId":"SizeRestrictions_BODY","action":"BLOCK"}}]"#,
        ),
        ("rate_based_rule_list", "[]"),
        ("non_terminating_matching_rules", "[]"),
        ("terminating_rule_match_details", "[]"),
        ("format_version", "1"),
        ("_floe_source_key", "k"),
        ("_floe_ingested_at", "7"),
        (
            "_floe_extra",
            r#"{"clientAsn":64500,"httpRequest":{"scheme":"https"},"requestHeadersInserted":null}"#,
        ),
    ] {
        assert_eq!(
            value(&batch, column, 0).as_deref(),
            Some(expected),
            "{column}"
        );
    }
    assert_eq!(value(&batch, "client_ip", 1), None);
    assert_eq!(value(&batch, "_floe_extra", 1), None);
}

#[test]
fn a_request_without_a_time_is_refused() {
    for line in [
        r#"{"action":"ALLOW"}"#,
        r#"{"timestamp":9223372036854775807}"#,
    ] {
        let error = Source::Waf.parse(line.as_bytes(), &ctx()).unwrap_err();
        assert!(error.to_string().contains("timestamp"), "{error}");
    }
    assert!(Source::Waf.parse(b"{\"timestamp\":1", &ctx()).is_err());
}

#[test]
fn a_part_per_day_and_nothing_for_an_empty_file() {
    let next = ALLOWED.replace("1712236800000", "1712275200000");
    let parts = Source::Waf.parse_by_day(format!("{next}\n{BLOCKED}\n").as_bytes(), &ctx());
    let rows: Vec<_> = parts.unwrap().iter().map(|(_, b)| b.num_rows()).collect();
    assert_eq!(rows, [1, 1]);
    assert!(Source::Waf.parse_by_day(b"", &ctx()).unwrap().is_empty());
}
