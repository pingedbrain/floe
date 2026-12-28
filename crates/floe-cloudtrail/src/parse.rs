use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::io::Read;
use std::sync::Arc;

use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

use arrow_array::{
    ArrayRef, BooleanArray, ListArray, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray, new_null_array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Fields};
use flate2::read::MultiGzDecoder;

use crate::error::CoreError;
use crate::schema::cloudtrail_schema;

/// Per-object values that every row of a file shares.
pub struct RowContext {
    pub source_key: String,
    pub ingested_at_us: i64,
}

/// Size of the unzipped data, from the last 4 bytes of the gzip file. Only a hint (the file may be
/// corrupt), so it is capped at the best ratio gzip can reach.
pub fn unzipped_size(gz: &[u8]) -> usize {
    let size = gz.last_chunk().map_or(0, |b| u32::from_le_bytes(*b));
    (size as usize).min(gz.len().saturating_mul(1032))
}

/// Never gives more than `unzipped_size`, so a caller that checked it knows the memory this takes. A
/// file that holds more has a false size, or is several gzip files in one, and is an error.
pub fn gunzip(bytes: &[u8]) -> Result<Vec<u8>, CoreError> {
    let size = unzipped_size(bytes);
    // With some room to spare: `read_to_end` grows a full buffer before it sees the end.
    let mut out = Vec::with_capacity(size + 32);
    MultiGzDecoder::new(bytes)
        .take(size as u64 + 1)
        .read_to_end(&mut out)
        .map_err(CoreError::Gzip)?;
    if out.len() > size {
        let more = std::io::Error::other("holds more data than the size at its end says");
        return Err(CoreError::Gzip(more));
    }
    Ok(out)
}

/// A JSON string: borrowed from the input, owned only when it has escapes.
struct Str<'a>(Cow<'a, str>);

impl<'de: 'a, 'a> Deserialize<'de> for Str<'a> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct StrVisitor;
        impl<'de> Visitor<'de> for StrVisitor {
            type Value = Str<'de>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a string")
            }
            fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Str<'de>, E> {
                Ok(Str(Cow::Borrowed(v)))
            }
            fn visit_str<E>(self, v: &str) -> Result<Str<'de>, E> {
                Ok(Str(Cow::Owned(v.to_string())))
            }
        }
        d.deserialize_str(StrVisitor)
    }
}

impl Str<'_> {
    fn get(&self) -> &str {
        &self.0
    }
}

#[derive(Deserialize)]
struct Root<'a> {
    #[serde(rename = "Records", borrow)]
    records: Option<Vec<Record<'a>>>,
}

/// One CloudTrail record, read in one pass over the input (see its `Deserialize`).
#[derive(Default)]
struct Record<'a> {
    event_id: Option<Str<'a>>,
    event_time: Option<Str<'a>>,
    event_version: Option<Str<'a>>,
    event_source: Option<Str<'a>>,
    event_name: Option<Str<'a>>,
    aws_region: Option<Str<'a>>,
    source_ip_address: Option<Str<'a>>,
    user_agent: Option<Str<'a>>,
    error_code: Option<Str<'a>>,
    error_message: Option<Str<'a>>,
    request_id: Option<Str<'a>>,
    shared_event_id: Option<Str<'a>>,
    read_only: Option<bool>,
    management_event: Option<bool>,
    event_type: Option<Str<'a>>,
    event_category: Option<Str<'a>>,
    recipient_account_id: Option<Str<'a>>,
    user_identity: Option<UserIdentity<'a>>,
    resources: Option<Vec<Resource<'a>>>,
    tls_details: Option<TlsDetails<'a>>,
    // Kept as the original bytes: no re-serialization, no reordering.
    request_parameters: Option<&'a RawValue>,
    response_elements: Option<&'a RawValue>,
    additional_event_data: Option<&'a RawValue>,
    /// Keys without a column, for `_floe_extra`.
    extra: Vec<(Str<'a>, &'a RawValue)>,
}

/// By hand, not derived: `#[serde(flatten)]` for the unknown keys buffers the values, which breaks
/// `RawValue`. A repeated key keeps its last value.
impl<'de: 'a, 'a> Deserialize<'de> for Record<'a> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct RecordVisitor;
        impl<'de> Visitor<'de> for RecordVisitor {
            type Value = Record<'de>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a CloudTrail record")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Record<'de>, A::Error> {
                let mut r = Record::default();
                while let Some(key) = map.next_key::<Str<'de>>()? {
                    match key.get() {
                        "eventID" => r.event_id = map.next_value()?,
                        "eventTime" => r.event_time = map.next_value()?,
                        "eventVersion" => r.event_version = map.next_value()?,
                        "eventSource" => r.event_source = map.next_value()?,
                        "eventName" => r.event_name = map.next_value()?,
                        "awsRegion" => r.aws_region = map.next_value()?,
                        "sourceIPAddress" => r.source_ip_address = map.next_value()?,
                        "userAgent" => r.user_agent = map.next_value()?,
                        "userIdentity" => r.user_identity = map.next_value()?,
                        "errorCode" => r.error_code = map.next_value()?,
                        "errorMessage" => r.error_message = map.next_value()?,
                        "requestParameters" => r.request_parameters = map.next_value()?,
                        "responseElements" => r.response_elements = map.next_value()?,
                        "additionalEventData" => r.additional_event_data = map.next_value()?,
                        "requestID" => r.request_id = map.next_value()?,
                        "sharedEventID" => r.shared_event_id = map.next_value()?,
                        "readOnly" => r.read_only = map.next_value()?,
                        "managementEvent" => r.management_event = map.next_value()?,
                        "eventType" => r.event_type = map.next_value()?,
                        "eventCategory" => r.event_category = map.next_value()?,
                        "recipientAccountId" => r.recipient_account_id = map.next_value()?,
                        "resources" => r.resources = map.next_value()?,
                        "tlsDetails" => r.tls_details = map.next_value()?,
                        _ => r.extra.push((key, map.next_value()?)),
                    }
                }
                Ok(r)
            }
        }
        d.deserialize_map(RecordVisitor)
    }
}

fn text<'a>(v: &'a Option<Str>) -> Option<&'a str> {
    v.as_ref().map(Str::get)
}

/// Raw JSON object as stored text. JSON `null` and absent both give NULL.
fn raw_text(v: Option<&RawValue>) -> Option<&str> {
    v.map(RawValue::get).filter(|s| *s != "null")
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Resource<'a> {
    #[serde(borrow)]
    #[serde(rename = "ARN")]
    arn: Option<Str<'a>>,
    account_id: Option<Str<'a>>,
    #[serde(rename = "type")]
    kind: Option<Str<'a>>,
}

/// The keys without a column as a JSON object string (sorted keys, original bytes).
/// None when there are none.
fn floe_extra(extra: &[(Str, &RawValue)]) -> Result<Option<String>, CoreError> {
    let all: BTreeMap<&str, &RawValue> = extra.iter().map(|(k, v)| (k.get(), *v)).collect();
    let mut out = String::new();
    for (k, v) in all {
        if !out.is_empty() {
            out.push(',');
        }
        out.push_str(&serde_json::to_string(k)?);
        out.push(':');
        out.push_str(v.get());
    }
    Ok((!out.is_empty()).then(|| format!("{{{out}}}")))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TlsDetails<'a> {
    #[serde(borrow)]
    tls_version: Option<Str<'a>>,
    cipher_suite: Option<Str<'a>>,
    client_provided_host_header: Option<Str<'a>>,
}

/// Known keys only: unknown keys inside userIdentity are dropped (MVP limitation).
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UserIdentity<'a> {
    #[serde(borrow)]
    #[serde(rename = "type")]
    kind: Option<Str<'a>>,
    principal_id: Option<Str<'a>>,
    arn: Option<Str<'a>>,
    account_id: Option<Str<'a>>,
    access_key_id: Option<Str<'a>>,
    user_name: Option<Str<'a>>,
    invoked_by: Option<Str<'a>>,
    session_context: Option<SessionContext<'a>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionContext<'a> {
    #[serde(borrow)]
    attributes: Option<Attributes<'a>>,
    session_issuer: Option<Issuer<'a>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Attributes<'a> {
    #[serde(borrow)]
    mfa_authenticated: Option<Str<'a>>,
    creation_date: Option<Str<'a>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Issuer<'a> {
    #[serde(borrow)]
    #[serde(rename = "type")]
    kind: Option<Str<'a>>,
    principal_id: Option<Str<'a>>,
    arn: Option<Str<'a>>,
    account_id: Option<Str<'a>>,
    user_name: Option<Str<'a>>,
}

/// eventTime is ISO 8601 with a `Z` (or offset); stored as UTC micros.
fn parse_event_time(s: &str) -> Result<i64, CoreError> {
    chrono::DateTime::parse_from_rfc3339(s)
        .map(|t| t.timestamp_micros())
        .map_err(|e| CoreError::InvalidRecord(format!("eventTime {s:?}: {e}")))
}

fn utf8<'a>(
    recs: &'a [Record<'a>],
    get: impl Fn(&'a Record<'a>) -> &'a Option<Str<'a>>,
) -> ArrayRef {
    let v: Vec<Option<&str>> = recs.iter().map(|r| text(get(r))).collect();
    Arc::new(StringArray::from(v))
}

fn raw_utf8<'a>(
    recs: &[Record<'a>],
    get: impl Fn(&Record<'a>) -> Option<&'a RawValue>,
) -> ArrayRef {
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
            a.and_then(|a| text(&a.creation_date))
                .map(parse_event_time)
                .transpose()
        })
        .collect::<Result<_, _>>()?;

    let scf = child(uif, "session_context");
    let attrs = struct_arr(
        child(scf, "attributes"),
        vec![
            opt_utf8(&at, |a| text(&a.mfa_authenticated)),
            Arc::new(TimestampMicrosecondArray::from(creation)),
        ],
        at.iter().map(Option::is_some).collect(),
    );
    let issuer = struct_arr(
        child(scf, "session_issuer"),
        vec![
            opt_utf8(&is, |i| text(&i.kind)),
            opt_utf8(&is, |i| text(&i.principal_id)),
            opt_utf8(&is, |i| text(&i.arn)),
            opt_utf8(&is, |i| text(&i.account_id)),
            opt_utf8(&is, |i| text(&i.user_name)),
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
            opt_utf8(&ui, |u| text(&u.kind)),
            opt_utf8(&ui, |u| text(&u.principal_id)),
            opt_utf8(&ui, |u| text(&u.arn)),
            opt_utf8(&ui, |u| text(&u.account_id)),
            opt_utf8(&ui, |u| text(&u.access_key_id)),
            opt_utf8(&ui, |u| text(&u.user_name)),
            opt_utf8(&ui, |u| text(&u.invoked_by)),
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
            opt_utf8(&flat, |r| text(&r.arn)),
            opt_utf8(&flat, |r| text(&r.account_id)),
            opt_utf8(&flat, |r| text(&r.kind)),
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

/// A record with its validated `eventTime` in UTC micros.
type Timed<'a> = (i64, Record<'a>);

fn records(json: &[u8]) -> Result<impl Iterator<Item = Result<Timed<'_>, CoreError>>, CoreError> {
    // Checking the whole text once is faster than string by string. Bytes that are not UTF-8 go
    // through `from_slice`, which reports where.
    let root: Root = match std::str::from_utf8(json) {
        Ok(text) => serde_json::from_str(text)?,
        Err(_) => serde_json::from_slice(json)?,
    };
    let records = root.records.ok_or(CoreError::MissingRecords)?;
    Ok(records.into_iter().map(|r| {
        let missing = |name| CoreError::InvalidRecord(format!("{name} missing"));
        let time = text(&r.event_time).ok_or_else(|| missing("eventTime"))?;
        let time = parse_event_time(time)?;
        if r.event_id.is_none() {
            return Err(missing("eventID"));
        }
        Ok((time, r))
    }))
}

/// One row per element of `Records`, in order.
pub fn parse_cloudtrail(json: &[u8], ctx: &RowContext) -> Result<RecordBatch, CoreError> {
    let (times, recs) = records(json)?.collect::<Result<(Vec<_>, Vec<_>), _>>()?;
    build(times, &recs, ctx)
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
    let mut by_day: BTreeMap<i32, (Vec<i64>, Vec<Record>)> = BTreeMap::new();
    for timed in records(json)? {
        let (time, record) = timed?;
        let day = by_day.entry(event_day(time)).or_default();
        day.0.push(time);
        day.1.push(record);
    }
    by_day
        .into_iter()
        .map(|(day, (times, recs))| Ok((day, build(times, &recs, ctx)?)))
        .collect()
}

fn build(times: Vec<i64>, recs: &[Record], ctx: &RowContext) -> Result<RecordBatch, CoreError> {
    let n = recs.len();
    let event_times: ArrayRef = Arc::new(TimestampMicrosecondArray::from(times));
    let extras: Vec<Option<String>> = recs
        .iter()
        .map(|r| floe_extra(&r.extra))
        .collect::<Result<_, _>>()?;

    let schema = cloudtrail_schema();
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for f in schema.fields() {
        let col: ArrayRef = match f.name().as_str() {
            "event_id" => utf8(recs, |r| &r.event_id),
            "event_time" => event_times.clone(),
            "event_version" => utf8(recs, |r| &r.event_version),
            "event_source" => utf8(recs, |r| &r.event_source),
            "event_name" => utf8(recs, |r| &r.event_name),
            "aws_region" => utf8(recs, |r| &r.aws_region),
            "source_ip_address" => utf8(recs, |r| &r.source_ip_address),
            "user_agent" => utf8(recs, |r| &r.user_agent),
            "error_code" => utf8(recs, |r| &r.error_code),
            "error_message" => utf8(recs, |r| &r.error_message),
            "request_id" => utf8(recs, |r| &r.request_id),
            "shared_event_id" => utf8(recs, |r| &r.shared_event_id),
            "read_only" => boolean(recs, |r| r.read_only),
            "management_event" => boolean(recs, |r| r.management_event),
            "request_parameters" => raw_utf8(recs, |r| r.request_parameters),
            "response_elements" => raw_utf8(recs, |r| r.response_elements),
            "additional_event_data" => raw_utf8(recs, |r| r.additional_event_data),
            "event_type" => utf8(recs, |r| &r.event_type),
            "event_category" => utf8(recs, |r| &r.event_category),
            "recipient_account_id" => utf8(recs, |r| &r.recipient_account_id),
            "_floe_source_key" => Arc::new(StringArray::from(vec![ctx.source_key.as_str(); n])),
            "_floe_ingested_at" => {
                Arc::new(TimestampMicrosecondArray::from(vec![ctx.ingested_at_us; n]))
            }
            "user_identity" => user_identity_array(recs, f.data_type())?,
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
                        opt_utf8(&items, |t| text(&t.tls_version)),
                        opt_utf8(&items, |t| text(&t.cipher_suite)),
                        opt_utf8(&items, |t| text(&t.client_provided_host_header)),
                    ],
                    items.iter().map(Option::is_some).collect(),
                )
            }
            "resources" => resources_array(recs, f.data_type()),

            _ => new_null_array(f.data_type(), n),
        };
        columns.push(col);
    }
    Ok(RecordBatch::try_new(schema, columns)?)
}
