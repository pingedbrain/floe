use std::collections::BTreeMap;
use std::io::Read;
use std::sync::Arc;

use serde_json::value::RawValue;

use arrow_array::{
    ArrayRef, BooleanArray, ListArray, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray, new_null_array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Fields};
use flate2::read::GzDecoder;

use crate::error::CoreError;
use crate::schema::cloudtrail_schema;

/// Per-object values that every row of a file shares.
pub struct RowContext {
    pub source_key: String,
    pub ingested_at_us: i64,
}

pub fn gunzip(bytes: &[u8]) -> Result<Vec<u8>, CoreError> {
    let mut out = Vec::new();
    GzDecoder::new(bytes)
        .read_to_end(&mut out)
        .map_err(CoreError::Gzip)?;
    Ok(out)
}

#[derive(serde::Deserialize)]
struct Root {
    #[serde(rename = "Records")]
    records: Option<Vec<Box<serde_json::value::RawValue>>>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Record {
    #[serde(rename = "eventID")]
    event_id: Option<String>,
    event_time: Option<String>,
    event_version: Option<String>,
    event_source: Option<String>,
    event_name: Option<String>,
    aws_region: Option<String>,
    #[serde(rename = "sourceIPAddress")]
    source_ip_address: Option<String>,
    user_agent: Option<String>,
    error_code: Option<String>,
    error_message: Option<String>,
    #[serde(rename = "requestID")]
    request_id: Option<String>,
    #[serde(rename = "sharedEventID")]
    shared_event_id: Option<String>,
    read_only: Option<bool>,
    management_event: Option<bool>,
    event_type: Option<String>,
    event_category: Option<String>,
    recipient_account_id: Option<String>,
    user_identity: Option<UserIdentity>,
    resources: Option<Vec<Resource>>,
    tls_details: Option<TlsDetails>,
    // Kept as the original bytes: no re-serialization, no reordering.
    request_parameters: Option<Box<RawValue>>,
    response_elements: Option<Box<RawValue>>,
    additional_event_data: Option<Box<RawValue>>,
}

/// Raw JSON object as stored text. JSON `null` and absent both give NULL.
fn raw_text(v: Option<&RawValue>) -> Option<&str> {
    v.map(RawValue::get).filter(|s| *s != "null")
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Resource {
    #[serde(rename = "ARN")]
    arn: Option<String>,
    account_id: Option<String>,
    #[serde(rename = "type")]
    kind: Option<String>,
}

/// Keys of the CloudTrail record that have a column. Anything else is `_floe_extra`.
const KNOWN_KEYS: &[&str] = &[
    "eventID",
    "eventTime",
    "eventVersion",
    "eventSource",
    "eventName",
    "awsRegion",
    "sourceIPAddress",
    "userAgent",
    "userIdentity",
    "errorCode",
    "errorMessage",
    "requestParameters",
    "responseElements",
    "additionalEventData",
    "requestID",
    "sharedEventID",
    "readOnly",
    "managementEvent",
    "eventType",
    "eventCategory",
    "recipientAccountId",
    "resources",
    "tlsDetails",
];

/// ponytail: each record is parsed three times (typed, raw map, extras). Fine at CloudTrail sizes; merge into one pass if profiling says so.
/// Top-level unknown keys as a JSON object string (sorted keys, original bytes).
/// None when there are none. Plain map, not `#[serde(flatten)]`: flatten buffers
/// through `Content`, which breaks `RawValue`.
fn floe_extra(raw: &str) -> Result<Option<String>, CoreError> {
    let all: BTreeMap<String, Box<RawValue>> = serde_json::from_str(raw)?;
    let mut out = String::new();
    for (k, v) in all
        .iter()
        .filter(|(k, _)| !KNOWN_KEYS.contains(&k.as_str()))
    {
        if !out.is_empty() {
            out.push(',');
        }
        out.push_str(&serde_json::to_string(k)?);
        out.push(':');
        out.push_str(v.get());
    }
    Ok((!out.is_empty()).then(|| format!("{{{out}}}")))
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct TlsDetails {
    tls_version: Option<String>,
    cipher_suite: Option<String>,
    client_provided_host_header: Option<String>,
}

/// Known keys only: unknown keys inside userIdentity are dropped (MVP limitation).
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct UserIdentity {
    #[serde(rename = "type")]
    kind: Option<String>,
    principal_id: Option<String>,
    arn: Option<String>,
    account_id: Option<String>,
    access_key_id: Option<String>,
    user_name: Option<String>,
    invoked_by: Option<String>,
    session_context: Option<SessionContext>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionContext {
    attributes: Option<Attributes>,
    session_issuer: Option<Issuer>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Attributes {
    mfa_authenticated: Option<String>,
    creation_date: Option<String>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Issuer {
    #[serde(rename = "type")]
    kind: Option<String>,
    principal_id: Option<String>,
    arn: Option<String>,
    account_id: Option<String>,
    user_name: Option<String>,
}

/// eventTime is ISO 8601 with a `Z` (or offset); stored as UTC micros.
fn parse_event_time(s: &str) -> Result<i64, CoreError> {
    chrono::DateTime::parse_from_rfc3339(s)
        .map(|t| t.timestamp_micros())
        .map_err(|e| CoreError::InvalidRecord(format!("eventTime {s:?}: {e}")))
}

fn utf8(recs: &[Record], get: impl Fn(&Record) -> Option<&String>) -> ArrayRef {
    let v: Vec<Option<&str>> = recs.iter().map(|r| get(r).map(String::as_str)).collect();
    Arc::new(StringArray::from(v))
}

fn raw_utf8(recs: &[Record], get: impl Fn(&Record) -> Option<&RawValue>) -> ArrayRef {
    let v: Vec<Option<&str>> = recs.iter().map(|r| raw_text(get(r))).collect();
    Arc::new(StringArray::from(v))
}

fn boolean(recs: &[Record], get: impl Fn(&Record) -> Option<bool>) -> ArrayRef {
    let v: Vec<Option<bool>> = recs.iter().map(get).collect();
    Arc::new(BooleanArray::from(v))
}

fn fields_of(dt: &DataType) -> &Fields {
    match dt {
        DataType::Struct(f) => f,
        other => panic!("schema mismatch: expected struct, got {other}"),
    }
}

fn child<'a>(fields: &'a Fields, name: &str) -> &'a Fields {
    fields_of(fields.find(name).expect("schema field").1.data_type())
}

fn opt_utf8<T>(items: &[Option<&T>], get: impl Fn(&T) -> Option<&str>) -> ArrayRef {
    let v: Vec<Option<&str>> = items.iter().map(|o| o.and_then(&get)).collect();
    Arc::new(StringArray::from(v))
}

fn struct_arr(fields: &Fields, children: Vec<ArrayRef>, valid: Vec<bool>) -> ArrayRef {
    Arc::new(StructArray::new(
        fields.clone(),
        children,
        Some(NullBuffer::from(valid)),
    ))
}

fn user_identity_array(recs: &[Record], dt: &DataType) -> Result<ArrayRef, CoreError> {
    let uif = fields_of(dt);
    let ui: Vec<Option<&UserIdentity>> = recs.iter().map(|r| r.user_identity.as_ref()).collect();
    let sc: Vec<Option<&SessionContext>> = ui
        .iter()
        .map(|u| u.and_then(|u| u.session_context.as_ref()))
        .collect();
    let at: Vec<Option<&Attributes>> = sc
        .iter()
        .map(|s| s.and_then(|s| s.attributes.as_ref()))
        .collect();
    let is: Vec<Option<&Issuer>> = sc
        .iter()
        .map(|s| s.and_then(|s| s.session_issuer.as_ref()))
        .collect();

    let creation: Vec<Option<i64>> = at
        .iter()
        .map(|a| {
            a.and_then(|a| a.creation_date.as_deref())
                .map(parse_event_time)
                .transpose()
        })
        .collect::<Result<_, _>>()?;

    let scf = child(uif, "session_context");
    let attrs = struct_arr(
        child(scf, "attributes"),
        vec![
            opt_utf8(&at, |a| a.mfa_authenticated.as_deref()),
            Arc::new(TimestampMicrosecondArray::from(creation)),
        ],
        at.iter().map(Option::is_some).collect(),
    );
    let issuer = struct_arr(
        child(scf, "session_issuer"),
        vec![
            opt_utf8(&is, |i| i.kind.as_deref()),
            opt_utf8(&is, |i| i.principal_id.as_deref()),
            opt_utf8(&is, |i| i.arn.as_deref()),
            opt_utf8(&is, |i| i.account_id.as_deref()),
            opt_utf8(&is, |i| i.user_name.as_deref()),
        ],
        is.iter().map(Option::is_some).collect(),
    );
    let session_context = struct_arr(
        scf,
        vec![attrs, issuer],
        sc.iter().map(Option::is_some).collect(),
    );

    Ok(struct_arr(
        uif,
        vec![
            opt_utf8(&ui, |u| u.kind.as_deref()),
            opt_utf8(&ui, |u| u.principal_id.as_deref()),
            opt_utf8(&ui, |u| u.arn.as_deref()),
            opt_utf8(&ui, |u| u.account_id.as_deref()),
            opt_utf8(&ui, |u| u.access_key_id.as_deref()),
            opt_utf8(&ui, |u| u.user_name.as_deref()),
            opt_utf8(&ui, |u| u.invoked_by.as_deref()),
            session_context,
        ],
        ui.iter().map(Option::is_some).collect(),
    ))
}

/// Absent or null gives a NULL list; `[]` gives an empty list. Two different states.
fn resources_array(recs: &[Record], dt: &DataType) -> ArrayRef {
    let DataType::List(elem) = dt else {
        panic!("schema mismatch: resources is not a list");
    };
    let lists: Vec<Option<&Vec<Resource>>> = recs.iter().map(|r| r.resources.as_ref()).collect();
    let lengths: Vec<usize> = lists.iter().map(|l| l.map_or(0, Vec::len)).collect();
    let flat: Vec<Option<&Resource>> = lists
        .iter()
        .flatten()
        .flat_map(|v| v.iter().map(Some))
        .collect();
    let values = struct_arr(
        fields_of(elem.data_type()),
        vec![
            opt_utf8(&flat, |r| r.arn.as_deref()),
            opt_utf8(&flat, |r| r.account_id.as_deref()),
            opt_utf8(&flat, |r| r.kind.as_deref()),
        ],
        vec![true; flat.len()],
    );
    Arc::new(ListArray::new(
        elem.clone(),
        OffsetBuffer::from_lengths(lengths),
        values,
        Some(NullBuffer::from(
            lists.iter().map(Option::is_some).collect::<Vec<bool>>(),
        )),
    ))
}

/// One row per element of `Records`, in order. Columns not parsed yet are NULL.
pub fn parse_cloudtrail(json: &[u8], ctx: &RowContext) -> Result<RecordBatch, CoreError> {
    let root: Root = serde_json::from_slice(json)?;
    let raws = root.records.ok_or(CoreError::MissingRecords)?;
    let refs: Vec<&RawValue> = raws.iter().map(|r| &**r).collect();
    build(&refs, ctx)
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct EventTimeOnly {
    event_time: Option<String>,
}

/// Days since 1970-01-01 (UTC) of a micros timestamp: the Iceberg `day` transform.
pub fn event_day(micros: i64) -> i32 {
    micros.div_euclid(86_400_000_000) as i32
}

/// `YYYY-MM-DD` of a day number: the partition directory name.
pub fn day_label(day: i32) -> String {
    chrono::DateTime::from_timestamp(i64::from(day) * 86_400, 0)
        .expect("day within chrono range")
        .format("%Y-%m-%d")
        .to_string()
}

/// One batch per UTC day of `eventTime`, ascending by day. Rows keep their order within a day.
/// No records gives no parts.
pub fn parse_cloudtrail_by_day(
    json: &[u8],
    ctx: &RowContext,
) -> Result<Vec<(i32, RecordBatch)>, CoreError> {
    let root: Root = serde_json::from_slice(json)?;
    let raws = root.records.ok_or(CoreError::MissingRecords)?;
    let mut by_day: BTreeMap<i32, Vec<&RawValue>> = BTreeMap::new();
    for raw in &raws {
        let t: EventTimeOnly = serde_json::from_str(raw.get())?;
        let s = t
            .event_time
            .ok_or_else(|| CoreError::InvalidRecord("eventTime missing".into()))?;
        by_day
            .entry(event_day(parse_event_time(&s)?))
            .or_default()
            .push(&**raw);
    }
    by_day
        .into_iter()
        .map(|(day, group)| Ok((day, build(&group, ctx)?)))
        .collect()
}

fn build(raws: &[&RawValue], ctx: &RowContext) -> Result<RecordBatch, CoreError> {
    let recs: Vec<Record> = raws
        .iter()
        .map(|raw| serde_json::from_str(raw.get()))
        .collect::<Result<_, _>>()?;
    let extras: Vec<Option<String>> = raws
        .iter()
        .map(|raw| floe_extra(raw.get()))
        .collect::<Result<_, _>>()?;
    let n = recs.len();

    let mut event_times = Vec::with_capacity(n);
    for r in &recs {
        if r.event_id.is_none() {
            return Err(CoreError::InvalidRecord("eventID missing".into()));
        }
        let raw = r
            .event_time
            .as_deref()
            .ok_or_else(|| CoreError::InvalidRecord("eventTime missing".into()))?;
        event_times.push(parse_event_time(raw)?);
    }

    let schema = cloudtrail_schema();
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for f in schema.fields() {
        let col: ArrayRef = match f.name().as_str() {
            "event_id" => utf8(&recs, |r| r.event_id.as_ref()),
            "event_time" => Arc::new(TimestampMicrosecondArray::from(event_times.clone())),
            "event_version" => utf8(&recs, |r| r.event_version.as_ref()),
            "event_source" => utf8(&recs, |r| r.event_source.as_ref()),
            "event_name" => utf8(&recs, |r| r.event_name.as_ref()),
            "aws_region" => utf8(&recs, |r| r.aws_region.as_ref()),
            "source_ip_address" => utf8(&recs, |r| r.source_ip_address.as_ref()),
            "user_agent" => utf8(&recs, |r| r.user_agent.as_ref()),
            "error_code" => utf8(&recs, |r| r.error_code.as_ref()),
            "error_message" => utf8(&recs, |r| r.error_message.as_ref()),
            "request_id" => utf8(&recs, |r| r.request_id.as_ref()),
            "shared_event_id" => utf8(&recs, |r| r.shared_event_id.as_ref()),
            "read_only" => boolean(&recs, |r| r.read_only),
            "management_event" => boolean(&recs, |r| r.management_event),
            "request_parameters" => raw_utf8(&recs, |r| r.request_parameters.as_deref()),
            "response_elements" => raw_utf8(&recs, |r| r.response_elements.as_deref()),
            "additional_event_data" => raw_utf8(&recs, |r| r.additional_event_data.as_deref()),
            "event_type" => utf8(&recs, |r| r.event_type.as_ref()),
            "event_category" => utf8(&recs, |r| r.event_category.as_ref()),
            "recipient_account_id" => utf8(&recs, |r| r.recipient_account_id.as_ref()),
            "_floe_source_key" => Arc::new(StringArray::from(vec![ctx.source_key.as_str(); n])),
            "_floe_ingested_at" => {
                Arc::new(TimestampMicrosecondArray::from(vec![ctx.ingested_at_us; n]))
            }
            "user_identity" => user_identity_array(&recs, f.data_type())?,
            "_floe_extra" => Arc::new(StringArray::from(
                extras
                    .iter()
                    .map(|e| e.as_deref())
                    .collect::<Vec<Option<&str>>>(),
            )),
            "tls_details" => {
                let items: Vec<Option<&TlsDetails>> =
                    recs.iter().map(|r| r.tls_details.as_ref()).collect();
                struct_arr(
                    fields_of(f.data_type()),
                    vec![
                        opt_utf8(&items, |t| t.tls_version.as_deref()),
                        opt_utf8(&items, |t| t.cipher_suite.as_deref()),
                        opt_utf8(&items, |t| t.client_provided_host_header.as_deref()),
                    ],
                    items.iter().map(Option::is_some).collect(),
                )
            }
            "resources" => resources_array(&recs, f.data_type()),

            _ => new_null_array(f.data_type(), n),
        };
        columns.push(col);
    }
    Ok(RecordBatch::try_new(schema, columns)?)
}
