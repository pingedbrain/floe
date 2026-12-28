//! GuardDuty findings, as GuardDuty exports them to S3: one JSON object after another, one per line.
use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::error::CoreError;
use crate::parse::{
    Extra, RowContext, Str, Timed, leftover, micros_array, object, parse_time, raw_text, text,
};
use crate::schema::guardduty_schema;

object!(Finding {
    "id" => id: Str<'a>,
    "updatedAt" => updated_at: Str<'a>,
    "createdAt" => created_at: Str<'a>,
    "type" => kind: Str<'a>,
    "severity" => severity: f64,
    "confidence" => confidence: f64,
    "title" => title: Str<'a>,
    "description" => description: Str<'a>,
    "accountId" => account_id: Str<'a>,
    "region" => region: Str<'a>,
    "partition" => partition: Str<'a>,
    "arn" => arn: Str<'a>,
    "schemaVersion" => schema_version: Str<'a>,
    "resource" => resource: &'a RawValue,
    "service" => service: &'a RawValue,
});

/// What is copied out of `resource` and `service` into columns. They also stay in there.
#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct Inside {
    resource_type: Option<String>,
    count: Option<i64>,
    event_first_seen: Option<String>,
    event_last_seen: Option<String>,
    action: Option<Action>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Action {
    action_type: Option<String>,
}

/// Nothing at all when the shape is another one: the original is stored whole anyway.
fn inside(raw: Option<&RawValue>) -> Inside {
    let inside = raw_text(raw).and_then(|raw| serde_json::from_str(raw).ok());
    inside.unwrap_or_default()
}

/// Every finding, with its validated `updatedAt` in UTC micros.
pub(crate) fn findings(
    json: &[u8],
) -> Result<impl Iterator<Item = Result<Timed<Finding<'_>>, CoreError>>, CoreError> {
    let findings = serde_json::Deserializer::from_slice(json).into_iter::<Finding>();
    Ok(findings.map(|finding| {
        let finding = finding?;
        let missing = |name| CoreError::InvalidRecord(format!("{name} missing"));
        if finding.id.is_none() {
            return Err(missing("id"));
        }
        let time = text(&finding.updated_at).ok_or_else(|| missing("updatedAt"))?;
        let time = parse_time(time)
            .ok_or_else(|| CoreError::InvalidRecord(format!("updatedAt {time:?} is not a date")))?;
        Ok((time, finding))
    }))
}

/// A creation date that the column cannot hold stays here as it came.
fn floe_extra(f: &Finding) -> Result<Option<String>, CoreError> {
    let odd = text(&f.created_at).filter(|d| parse_time(d).is_none());
    let odd = odd.map(serde_json::to_string).transpose()?;
    leftover(&f.extra, [("createdAt", odd)])
}

pub(crate) fn build(
    times: Vec<i64>,
    findings: &[Finding],
    ctx: &RowContext,
) -> Result<RecordBatch, CoreError> {
    let n = findings.len();
    let extras = findings.iter().map(floe_extra);
    let extras = extras.collect::<Result<Vec<_>, _>>()?;
    let resources: Vec<Inside> = findings.iter().map(|f| inside(f.resource)).collect();
    let services: Vec<Inside> = findings.iter().map(|f| inside(f.service)).collect();

    let strings = |get: for<'a> fn(&'a Finding<'_>) -> Option<&'a str>| -> ArrayRef {
        Arc::new(StringArray::from_iter(findings.iter().map(get)))
    };
    let numbers = |get: fn(&Finding) -> Option<f64>| -> ArrayRef {
        Arc::new(Float64Array::from_iter(findings.iter().map(get)))
    };
    let seen = |get: fn(&Inside) -> Option<&str>| -> ArrayRef {
        let times = services.iter().map(|s| get(s).and_then(parse_time));
        micros_array(times.collect())
    };
    // In the order of the schema.
    let columns = vec![
        strings(|f| text(&f.id)),
        micros_array(times.into_iter().map(Some).collect()),
        micros_array(
            findings
                .iter()
                .map(|f| text(&f.created_at).and_then(parse_time))
                .collect(),
        ),
        strings(|f| text(&f.kind)),
        numbers(|f| f.severity),
        numbers(|f| f.confidence),
        strings(|f| text(&f.title)),
        strings(|f| text(&f.description)),
        strings(|f| text(&f.account_id)),
        strings(|f| text(&f.region)),
        strings(|f| text(&f.partition)),
        strings(|f| text(&f.arn)),
        strings(|f| text(&f.schema_version)),
        Arc::new(StringArray::from_iter(
            resources.iter().map(|r| r.resource_type.as_deref()),
        )),
        Arc::new(StringArray::from_iter(services.iter().map(|s| {
            s.action.as_ref().and_then(|a| a.action_type.as_deref())
        }))),
        Arc::new(Int64Array::from_iter(services.iter().map(|s| s.count))),
        seen(|s| s.event_first_seen.as_deref()),
        seen(|s| s.event_last_seen.as_deref()),
        strings(|f| raw_text(f.resource)),
        strings(|f| raw_text(f.service)),
        Arc::new(StringArray::from(vec![ctx.source_key.as_str(); n])),
        micros_array(vec![Some(ctx.ingested_at_us); n]),
        Arc::new(StringArray::from_iter(extras)),
    ];
    Ok(RecordBatch::try_new(guardduty_schema(), columns)?)
}
