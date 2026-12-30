//! AWS WAF logs: a JSON object per line, one for each request that a web ACL looked at.
use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use serde_json::value::RawValue;

use crate::error::CoreError;
use crate::parse::{Extra, RowContext, Str, Timed, leftover, micros_array, object, raw_text, text};
use crate::schema::waf_schema;

object!(Request {
    "timestamp" => timestamp: i64,
    "formatVersion" => format_version: i32,
    "webaclId" => web_acl_id: Str<'a>,
    "terminatingRuleId" => terminating_rule_id: Str<'a>,
    "terminatingRuleType" => terminating_rule_type: Str<'a>,
    "action" => action: Str<'a>,
    "terminatingRuleMatchDetails" => terminating_rule_match_details: &'a RawValue,
    "httpSourceName" => http_source_name: Str<'a>,
    "httpSourceId" => http_source_id: Str<'a>,
    "ruleGroupList" => rule_group_list: &'a RawValue,
    "rateBasedRuleList" => rate_based_rule_list: &'a RawValue,
    "nonTerminatingMatchingRules" => non_terminating_matching_rules: &'a RawValue,
    "responseCodeSent" => response_code_sent: i32,
    "httpRequest" => http: Http<'a>,
    "labels" => labels: &'a RawValue,
    "ja3Fingerprint" => ja3_fingerprint: Str<'a>,
    "ja4Fingerprint" => ja4_fingerprint: Str<'a>,
});

object!(Http {
    "clientIp" => client_ip: Str<'a>,
    "country" => country: Str<'a>,
    "headers" => headers: &'a RawValue,
    "uri" => uri: Str<'a>,
    "args" => args: Str<'a>,
    "httpVersion" => http_version: Str<'a>,
    "httpMethod" => http_method: Str<'a>,
    "requestId" => request_id: Str<'a>,
});

/// Every request, with its validated `timestamp` in UTC micros.
pub(crate) fn requests(text: &str) -> impl Iterator<Item = Result<Timed<Request<'_>>, CoreError>> {
    let requests = serde_json::Deserializer::from_str(text).into_iter::<Request>();
    requests.map(|request| {
        let request = request?;
        let time = request.timestamp.and_then(|ms| ms.checked_mul(1000));
        let time = time.ok_or_else(|| {
            CoreError::InvalidRecord("timestamp missing, or it is not a time".into())
        })?;
        Ok((time, request))
    })
}

fn floe_extra(r: &Request) -> Result<Option<String>, CoreError> {
    let http = r.http.as_ref().map(|h| leftover(&h.extra, []));
    leftover(&r.extra, [("httpRequest", http.transpose()?.flatten())])
}

pub(crate) fn build(
    times: Vec<i64>,
    requests: &[Request],
    ctx: &RowContext,
) -> Result<RecordBatch, CoreError> {
    let n = requests.len();
    let extras = requests.iter().map(floe_extra);
    let extras = extras.collect::<Result<Vec<_>, _>>()?;

    let strings = |get: for<'a> fn(&'a Request<'_>) -> Option<&'a str>| -> ArrayRef {
        Arc::new(StringArray::from_iter(requests.iter().map(get)))
    };
    let http = |get: for<'a> fn(&'a Http<'_>) -> Option<&'a str>| -> ArrayRef {
        let values = requests.iter().map(|r| r.http.as_ref().and_then(get));
        Arc::new(StringArray::from_iter(values))
    };
    let numbers = |get: fn(&Request) -> Option<i32>| -> ArrayRef {
        Arc::new(Int32Array::from_iter(requests.iter().map(get)))
    };
    // In the order of the schema.
    let columns = vec![
        micros_array(times.into_iter().map(Some).collect()),
        strings(|r| text(&r.action)),
        strings(|r| text(&r.web_acl_id)),
        strings(|r| text(&r.terminating_rule_id)),
        strings(|r| text(&r.terminating_rule_type)),
        http(|h| text(&h.client_ip)),
        http(|h| text(&h.country)),
        http(|h| text(&h.http_method)),
        http(|h| text(&h.uri)),
        http(|h| text(&h.args)),
        http(|h| text(&h.http_version)),
        http(|h| text(&h.request_id)),
        http(|h| raw_text(h.headers)),
        strings(|r| text(&r.http_source_name)),
        strings(|r| text(&r.http_source_id)),
        numbers(|r| r.response_code_sent),
        strings(|r| raw_text(r.labels)),
        strings(|r| raw_text(r.rule_group_list)),
        strings(|r| raw_text(r.rate_based_rule_list)),
        strings(|r| raw_text(r.non_terminating_matching_rules)),
        strings(|r| raw_text(r.terminating_rule_match_details)),
        strings(|r| text(&r.ja3_fingerprint)),
        strings(|r| text(&r.ja4_fingerprint)),
        numbers(|r| r.format_version),
        Arc::new(StringArray::from(vec![ctx.source_key.as_str(); n])),
        micros_array(vec![Some(ctx.ingested_at_us); n]),
        Arc::new(StringArray::from_iter(extras)),
    ];
    Ok(RecordBatch::try_new(waf_schema(), columns)?)
}
