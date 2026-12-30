use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::io::{Read, Write};
use std::sync::Arc;

use serde::de::Visitor;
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
use crate::source::Source;

/// Per-object values that every row of a file shares.
pub struct RowContext {
    pub source_key: String,
    pub ingested_at_us: i64,
}

/// How a gzip file starts.
const GZIP: [u8; 3] = [0x1f, 0x8b, 8];

/// Size of the unzipped data, to know the memory that `gunzip` takes.
///
/// The last 4 bytes of a gzip file have it. But a file can be several gzip files in a row, as the access
/// logs of a load balancer are, and those bytes are only about the last one. Then it is unzipped to count,
/// without keeping it.
///
/// Only a hint, because the file may be corrupt: `gunzip` is told not to go over it.
pub fn unzipped_size(gz: &[u8]) -> usize {
    // These bytes can also be there by chance, and then counting gives the same size.
    let several = gz.windows(GZIP.len()).skip(1).any(|bytes| bytes == GZIP);
    if several {
        let mut unzipped = MultiGzDecoder::new(gz).take(u32::MAX.into());
        let mut count = Count(0);
        // What is wrong with the file is for `gunzip` to say.
        let _ = std::io::copy(&mut unzipped, &mut count);
        return count.0;
    }
    let size = gz.last_chunk().map_or(0, |b| u32::from_le_bytes(*b));
    // The best ratio that gzip can reach.
    (size as usize).min(gz.len().saturating_mul(1032))
}

struct Count(usize);

impl Write for Count {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Never gives more than `size`, which comes from `unzipped_size`: the caller knows the memory this
/// takes. A file that holds more has a false size, and is an error.
pub fn gunzip(bytes: &[u8], size: usize) -> Result<Vec<u8>, CoreError> {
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
pub(crate) struct Str<'a>(Cow<'a, str>);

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
    pub(crate) fn get(&self) -> &str {
        &self.0
    }
}

#[derive(Deserialize)]
struct Root<'a> {
    #[serde(rename = "Records", borrow)]
    records: Option<Vec<Record<'a>>>,
}

/// Keys without a column and their original bytes, for `_floe_extra`.
pub(crate) type Extra<'a> = Vec<(Str<'a>, &'a RawValue)>;

/// A JSON object with a field per known key, read in one pass, that keeps the unknown ones in `extra`.
/// Not derived: `#[serde(flatten)]` for the unknown keys buffers the values, which breaks `RawValue`.
/// A repeated key keeps its last value.
macro_rules! object {
    ($name:ident { $($key:literal => $field:ident: $ty:ty,)* }) => {
        #[derive(Default)]
        pub(crate) struct $name<'a> {
            $($field: Option<$ty>,)*
            extra: Extra<'a>,
        }

        impl<'de: 'a, 'a> serde::Deserialize<'de> for $name<'a> {
            fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                struct ObjectVisitor;
                impl<'de> serde::de::Visitor<'de> for ObjectVisitor {
                    type Value = $name<'de>;
                    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                        f.write_str(concat!("a ", stringify!($name), " object"))
                    }
                    fn visit_map<A: serde::de::MapAccess<'de>>(
                        self,
                        mut map: A,
                    ) -> Result<Self::Value, A::Error> {
                        let mut object = $name::default();
                        while let Some(key) = map.next_key::<Str<'de>>()? {
                            match key.get() {
                                $($key => object.$field = map.next_value()?,)*
                                _ => object.extra.push((key, map.next_value()?)),
                            }
                        }
                        Ok(object)
                    }
                }
                d.deserialize_map(ObjectVisitor)
            }
        }
    };
}
pub(crate) use object;

// The `RawValue` ones are stored as the original bytes: no re-serialization, no reordering.
object!(Record {
    "eventID" => event_id: Str<'a>,
    "eventTime" => event_time: Str<'a>,
    "eventVersion" => event_version: Str<'a>,
    "eventSource" => event_source: Str<'a>,
    "eventName" => event_name: Str<'a>,
    "awsRegion" => aws_region: Str<'a>,
    "sourceIPAddress" => source_ip_address: Str<'a>,
    "userAgent" => user_agent: Str<'a>,
    "userIdentity" => user_identity: UserIdentity<'a>,
    "errorCode" => error_code: Str<'a>,
    "errorMessage" => error_message: Str<'a>,
    "requestParameters" => request_parameters: &'a RawValue,
    "responseElements" => response_elements: &'a RawValue,
    "additionalEventData" => additional_event_data: &'a RawValue,
    "requestID" => request_id: Str<'a>,
    "sharedEventID" => shared_event_id: Str<'a>,
    "readOnly" => read_only: bool,
    "managementEvent" => management_event: bool,
    "eventType" => event_type: Str<'a>,
    "eventCategory" => event_category: Str<'a>,
    "recipientAccountId" => recipient_account_id: Str<'a>,
    "resources" => resources: Vec<Resource<'a>>,
    "tlsDetails" => tls_details: TlsDetails<'a>,
});

object!(Resource {
    "ARN" => arn: Str<'a>,
    "accountId" => account_id: Str<'a>,
    "type" => kind: Str<'a>,
});

object!(TlsDetails {
    "tlsVersion" => tls_version: Str<'a>,
    "cipherSuite" => cipher_suite: Str<'a>,
    "clientProvidedHostHeader" => client_provided_host_header: Str<'a>,
});

object!(UserIdentity {
    "type" => kind: Str<'a>,
    "principalId" => principal_id: Str<'a>,
    "arn" => arn: Str<'a>,
    "accountId" => account_id: Str<'a>,
    "accessKeyId" => access_key_id: Str<'a>,
    "userName" => user_name: Str<'a>,
    "invokedBy" => invoked_by: Str<'a>,
    "sessionContext" => session_context: SessionContext<'a>,
});

object!(SessionContext {
    "attributes" => attributes: Attributes<'a>,
    "sessionIssuer" => session_issuer: Issuer<'a>,
});

object!(Attributes {
    "mfaAuthenticated" => mfa_authenticated: Str<'a>,
    "creationDate" => creation_date: Str<'a>,
});

object!(Issuer {
    "type" => kind: Str<'a>,
    "principalId" => principal_id: Str<'a>,
    "arn" => arn: Str<'a>,
    "accountId" => account_id: Str<'a>,
    "userName" => user_name: Str<'a>,
});

pub(crate) fn text<'a>(v: &'a Option<Str>) -> Option<&'a str> {
    v.as_ref().map(Str::get)
}

/// Raw JSON object as stored text. JSON `null` and absent both give NULL.
pub(crate) fn raw_text(v: Option<&RawValue>) -> Option<&str> {
    v.map(RawValue::get).filter(|s| *s != "null")
}

/// `extra` plus what is left of the objects inside, as JSON object text: sorted keys, original bytes.
/// None when nothing is left.
pub(crate) fn leftover<const N: usize>(
    extra: &Extra,
    inside: [(&str, Option<String>); N],
) -> Result<Option<String>, CoreError> {
    let own = extra.iter().map(|(k, v)| (k.get(), Cow::from(v.get())));
    let inside = inside.into_iter().filter_map(|(k, v)| Some((k, v?.into())));
    let all: BTreeMap<&str, Cow<str>> = own.chain(inside).collect();
    let mut out = String::new();
    for (k, v) in all {
        out.push(if out.is_empty() { '{' } else { ',' });
        out.push_str(&serde_json::to_string(k)?);
        out.push(':');
        out.push_str(&v);
    }
    Ok((!out.is_empty()).then(|| out + "}"))
}

/// Everything in the event that has no column, each key at the place it had: `_floe_extra`.
fn floe_extra(r: &Record) -> Result<Option<String>, CoreError> {
    let identity = match &r.user_identity {
        Some(u) => {
            let session = match &u.session_context {
                Some(s) => {
                    let attributes = s.attributes.as_ref().map(attributes_leftover);
                    let issuer = s.session_issuer.as_ref().map(|i| leftover(&i.extra, []));
                    let inside = [
                        ("attributes", attributes.transpose()?.flatten()),
                        ("sessionIssuer", issuer.transpose()?.flatten()),
                    ];
                    leftover(&s.extra, inside)?
                }
                None => None,
            };
            leftover(&u.extra, [("sessionContext", session)])?
        }
        None => None,
    };
    let tls = r.tls_details.as_ref().map(|t| leftover(&t.extra, []));
    let inside = [
        ("userIdentity", identity),
        ("tlsDetails", tls.transpose()?.flatten()),
        ("resources", resources_leftover(r.resources.as_deref())?),
    ];
    leftover(&r.extra, inside)
}

/// A creation date that the column cannot hold stays here as it came.
fn attributes_leftover(a: &Attributes) -> Result<Option<String>, CoreError> {
    let odd = text(&a.creation_date).filter(|d| parse_time(d).is_none());
    let odd = odd.map(serde_json::to_string).transpose()?;
    leftover(&a.extra, [("creationDate", odd)])
}

/// One entry per resource, `{}` for the ones with nothing left. None when none has.
fn resources_leftover(resources: Option<&[Resource]>) -> Result<Option<String>, CoreError> {
    let resources = resources.unwrap_or_default();
    if resources.iter().all(|r| r.extra.is_empty()) {
        return Ok(None);
    }
    let left = resources
        .iter()
        .map(|r| Ok(leftover(&r.extra, [])?.unwrap_or_else(|| "{}".into())))
        .collect::<Result<Vec<_>, CoreError>>()?;
    Ok(Some(format!("[{}]", left.join(","))))
}

/// ISO 8601 with a `Z` (or offset), as UTC micros. None for anything else.
pub(crate) fn parse_time(s: &str) -> Option<i64> {
    let time = chrono::DateTime::parse_from_rfc3339(s).ok()?;
    Some(time.timestamp_micros())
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

fn user_identity_array(recs: &[Record], dt: &DataType) -> ArrayRef {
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
        .map(|a| a.and_then(|a| text(&a.creation_date)).and_then(parse_time))
        .collect();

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

    struct_arr(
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
    )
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

/// An event with its validated time in UTC micros.
pub(crate) type Timed<T> = (i64, T);

pub(crate) fn records(
    json: &[u8],
) -> Result<impl Iterator<Item = Result<Timed<Record<'_>>, CoreError>>, CoreError> {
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
        let time = parse_time(time)
            .ok_or_else(|| CoreError::InvalidRecord(format!("eventTime {time:?} is not a date")))?;
        if r.event_id.is_none() {
            return Err(missing("eventID"));
        }
        Ok((time, r))
    }))
}

/// One row per element of `Records`, in order.
pub fn parse_cloudtrail(json: &[u8], ctx: &RowContext) -> Result<RecordBatch, CoreError> {
    Source::CloudTrail.parse(json, ctx)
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
    Source::CloudTrail.parse_by_day(json, ctx)
}

pub(crate) fn by_day<T>(
    events: impl Iterator<Item = Result<Timed<T>, CoreError>>,
    build: impl Fn(Vec<i64>, &[T]) -> Result<RecordBatch, CoreError>,
) -> Result<Vec<(i32, RecordBatch)>, CoreError> {
    let mut by_day: BTreeMap<i32, (Vec<i64>, Vec<T>)> = BTreeMap::new();
    for timed in events {
        let (time, event) = timed?;
        let day = by_day.entry(event_day(time)).or_default();
        day.0.push(time);
        day.1.push(event);
    }
    by_day
        .into_iter()
        .map(|(day, (times, events))| Ok((day, build(times, &events)?)))
        .collect()
}

pub(crate) fn micros_array(times: Vec<Option<i64>>) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from(times))
}

pub(crate) fn build(
    times: Vec<i64>,
    recs: &[Record],
    ctx: &RowContext,
) -> Result<RecordBatch, CoreError> {
    let n = recs.len();
    let event_times: ArrayRef = Arc::new(TimestampMicrosecondArray::from(times));
    let extras: Vec<Option<String>> = recs.iter().map(floe_extra).collect::<Result<_, _>>()?;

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
            "user_identity" => user_identity_array(recs, f.data_type()),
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
