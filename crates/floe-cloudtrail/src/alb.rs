//! Access logs of Application Load Balancers: a line per request, with its values in a fixed order that
//! AWS makes longer at the end. A `-` means that there is no value.
//!
//! The client writes the values from the request line on. It must not be able to stop a file, so a line
//! that cannot be told apart is a row all the same: with the values before those, and the whole line in
//! `_floe_extra`.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray};

use crate::columns::Values;
use crate::error::CoreError;
use crate::parse::{RowContext, Timed, micros_array, parse_time};
use crate::schema::alb_schema;

/// The fields that have a column.
const FIELDS: usize = 36;
/// The fields before the request line. AWS writes these alone.
const OWN: usize = 12;
/// `time`, which is `event_time`.
const TIME: usize = 1;

/// Whether AWS puts the field in quotes, by position from 0.
fn is_quoted(field: usize) -> bool {
    matches!(field, 12 | 13 | 17..=19 | 22..=28 | 30..=32)
}

/// Every request, with its validated `time` in UTC micros.
pub(crate) fn requests(text: &str) -> impl Iterator<Item = Result<Timed<&str>, CoreError>> {
    // Not `lines`: it takes a `\r` away.
    let lines = text.split('\n').enumerate();
    lines.filter(|(_, line)| !line.is_empty()).map(|(i, line)| {
        let invalid = |what: &str| CoreError::InvalidRecord(format!("line {}: {what}", i + 1));
        let time = line.split(' ').nth(TIME).and_then(parse_time);
        let time = time.ok_or_else(|| invalid("`time` is not a date"))?;
        if line.split(' ').nth(OWN).is_none() {
            return Err(invalid("it ends before the request"));
        }
        Ok((time, line))
    })
}

/// The values of a line, without their quotes. None when the quotes are not where AWS puts them.
fn values(line: &str) -> Option<Vec<&str>> {
    let mut values = Vec::with_capacity(FIELDS);
    let mut rest = Some(line);
    while let Some(text) = rest {
        let quoted = text.strip_prefix('"');
        let value = match quoted {
            // A quote inside has no space after it.
            Some(inside) => match inside.split_once("\" ") {
                Some((value, after)) => {
                    rest = Some(after);
                    value
                }
                None => {
                    rest = None;
                    inside.strip_suffix('"')?
                }
            },
            None => match text.split_once(' ') {
                Some((value, after)) => {
                    rest = Some(after);
                    value
                }
                None => {
                    rest = None;
                    text
                }
            },
        };
        let field = values.len();
        if field < FIELDS && quoted.is_some() != is_quoted(field) && value != "-" {
            return None;
        }
        values.push(value);
    }
    Some(values)
}

fn known(value: &str) -> Option<&str> {
    Some(value).filter(|v| *v != "-")
}

/// `ip:port`. An IPv6 address loses its brackets, to compare with the ones of other logs.
fn address(value: Option<&str>) -> [Option<&str>; 2] {
    let split = value.and_then(|v| v.rsplit_once(':'));
    match split.filter(|(_, port)| port.parse::<u16>().is_ok()) {
        Some((ip, port)) => {
            let bare = ip.strip_prefix('[').and_then(|ip| ip.strip_suffix(']'));
            [Some(bare.unwrap_or(ip)), Some(port)]
        }
        None => [value, None],
    }
}

pub(crate) fn build(
    times: Vec<i64>,
    lines: &[&str],
    ctx: &RowContext,
) -> Result<RecordBatch, CoreError> {
    let schema = alb_schema();
    let n = lines.len();
    // The columns between `event_time` and the ones of floe, in the order of the line.
    let fields = &schema.fields()[1..schema.fields().len() - 3];
    let mut columns: Vec<Values> = fields
        .iter()
        .map(|f| Values::new(f.data_type(), parse_time))
        .collect();
    let mut extras: Vec<Option<String>> = Vec::with_capacity(n);
    for line in lines {
        let mut extra: BTreeMap<String, &str> = BTreeMap::new();
        let found = values(line).unwrap_or_else(|| {
            extra.insert("line".into(), line);
            line.split(' ').take(OWN).collect()
        });
        let value = |field: usize| found.get(field).copied().and_then(known);
        let row = [value(0), value(2)]
            .into_iter()
            .chain(address(value(3)))
            .chain(address(value(4)))
            .chain((5..FIELDS).map(value));
        for ((field, column), value) in fields.iter().zip(&mut columns).zip(row) {
            if let (false, Some(value)) = (column.push(value), value) {
                extra.insert(field.name().clone(), value);
            }
        }
        // Fields that AWS added later.
        for (i, value) in found.iter().enumerate().skip(FIELDS) {
            if let Some(value) = known(value) {
                extra.insert(format!("field_{}", i + 1), value);
            }
        }
        let extra = (!extra.is_empty()).then(|| serde_json::to_string(&extra));
        extras.push(extra.transpose()?);
    }

    let mut arrays: Vec<ArrayRef> = vec![micros_array(times.into_iter().map(Some).collect())];
    arrays.extend(columns.into_iter().map(Values::finish));
    arrays.push(Arc::new(StringArray::from(vec![
        ctx.source_key.as_str();
        n
    ])));
    arrays.push(micros_array(vec![Some(ctx.ingested_at_us); n]));
    arrays.push(Arc::new(StringArray::from(extras)));
    Ok(RecordBatch::try_new(schema, arrays)?)
}
