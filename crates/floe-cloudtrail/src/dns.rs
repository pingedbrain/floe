//! Route 53 Resolver query logs: a JSON object per line, one for each DNS query of a VPC.
use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::error::CoreError;
use crate::parse::{
    Extra, RowContext, Str, Timed, leftover, micros_array, object, parse_time, raw_text, text,
};
use crate::schema::dns_schema;

object!(Query {
    "query_timestamp" => query_timestamp: Str<'a>,
    "version" => version: Str<'a>,
    "account_id" => account_id: Str<'a>,
    "region" => region: Str<'a>,
    "vpc_id" => vpc_id: Str<'a>,
    "query_name" => query_name: Str<'a>,
    "query_type" => query_type: Str<'a>,
    "query_class" => query_class: Str<'a>,
    "rcode" => rcode: Str<'a>,
    "answers" => answers: &'a RawValue,
    "srcaddr" => srcaddr: Str<'a>,
    "srcport" => srcport: Str<'a>,
    "transport" => transport: Str<'a>,
    "srcids" => srcids: &'a RawValue,
    "firewall_rule_action" => firewall_rule_action: Str<'a>,
    "firewall_rule_group_id" => firewall_rule_group_id: Str<'a>,
    "firewall_domain_list_id" => firewall_domain_list_id: Str<'a>,
});

/// What is copied out of `srcids` into a column. It also stays in there.
#[derive(Deserialize)]
struct SourceIds {
    instance: Option<String>,
}

fn instance(q: &Query) -> Option<String> {
    let ids: SourceIds = serde_json::from_str(raw_text(q.srcids)?).ok()?;
    ids.instance
}

/// Every query, with its validated `query_timestamp` in UTC micros.
pub(crate) fn queries(log: &str) -> impl Iterator<Item = Result<Timed<Query<'_>>, CoreError>> {
    let queries = serde_json::Deserializer::from_str(log).into_iter::<Query>();
    queries.map(|query| {
        let query = query?;
        let time = text(&query.query_timestamp).and_then(parse_time);
        let time = time.ok_or_else(|| {
            CoreError::InvalidRecord("query_timestamp missing, or it is not a date".into())
        })?;
        Ok((time, query))
    })
}

fn port(q: &Query) -> Option<i32> {
    text(&q.srcport)?.parse().ok()
}

/// A port that the column cannot hold stays here as it came.
fn floe_extra(q: &Query) -> Result<Option<String>, CoreError> {
    let odd = text(&q.srcport).filter(|_| port(q).is_none());
    let odd = odd.map(serde_json::to_string).transpose()?;
    leftover(&q.extra, [("srcport", odd)])
}

pub(crate) fn build(
    times: Vec<i64>,
    queries: &[Query],
    ctx: &RowContext,
) -> Result<RecordBatch, CoreError> {
    let n = queries.len();
    let extras = queries.iter().map(floe_extra);
    let extras = extras.collect::<Result<Vec<_>, _>>()?;
    let strings = |get: for<'a> fn(&'a Query<'_>) -> Option<&'a str>| -> ArrayRef {
        Arc::new(StringArray::from_iter(queries.iter().map(get)))
    };
    // In the order of the schema.
    let columns = vec![
        micros_array(times.into_iter().map(Some).collect()),
        strings(|q| text(&q.version)),
        strings(|q| text(&q.account_id)),
        strings(|q| text(&q.region)),
        strings(|q| text(&q.vpc_id)),
        Arc::new(StringArray::from_iter(queries.iter().map(instance))),
        strings(|q| text(&q.query_name)),
        strings(|q| text(&q.query_type)),
        strings(|q| text(&q.query_class)),
        strings(|q| text(&q.rcode)),
        strings(|q| raw_text(q.answers)),
        strings(|q| text(&q.srcaddr)),
        Arc::new(Int32Array::from_iter(queries.iter().map(port))),
        strings(|q| text(&q.transport)),
        strings(|q| raw_text(q.srcids)),
        strings(|q| text(&q.firewall_rule_action)),
        strings(|q| text(&q.firewall_rule_group_id)),
        strings(|q| text(&q.firewall_domain_list_id)),
        Arc::new(StringArray::from(vec![ctx.source_key.as_str(); n])),
        micros_array(vec![Some(ctx.ingested_at_us); n]),
        Arc::new(StringArray::from_iter(extras)),
    ];
    Ok(RecordBatch::try_new(dns_schema(), columns)?)
}
