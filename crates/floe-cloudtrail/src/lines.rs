//! Logs with a request per line: values in a fixed order, some in quotes, and more at the end as AWS adds
//! them. A `-` means that there is no value.
//!
//! Clients write some of the values. They must not be able to stop a file, so a line that cannot be told
//! apart is a row all the same: with the values before those, and the whole line in `_floe_extra`.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::SchemaRef;

use crate::columns::Values;
use crate::error::CoreError;
use crate::parse::{RowContext, Timed, micros_array, parse_time};

/// The lines that are not empty, each one with its time. `time` says what is wrong with a line.
pub(crate) fn lines<'a>(
    text: &'a str,
    time: impl Fn(&'a str) -> Result<i64, &'static str>,
) -> impl Iterator<Item = Result<Timed<&'a str>, CoreError>> {
    // Not `str::lines`: it takes a `\r` away.
    let lines = text.split('\n').enumerate();
    lines
        .filter(|(_, line)| !line.is_empty())
        .map(move |(i, line)| match time(line) {
            Ok(time) => Ok((time, line)),
            Err(what) => Err(CoreError::InvalidRecord(format!("line {}: {what}", i + 1))),
        })
}

/// The values of a line, without their quotes. None when the quotes of one of the first `fields` are not
/// where AWS puts them.
pub(crate) fn values(
    line: &str,
    fields: usize,
    is_quoted: impl Fn(usize) -> bool,
) -> Option<Vec<&str>> {
    let mut values = Vec::with_capacity(fields);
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
        if field < fields && quoted.is_some() != is_quoted(field) && value != "-" {
            return None;
        }
        values.push(value);
    }
    Some(values)
}

pub(crate) fn known(value: &str) -> Option<&str> {
    Some(value).filter(|v| *v != "-")
}

/// `row` gives the values of a line for the columns between `event_time` and the ones of floe, in their
/// order. What has no column goes to the map, with its name.
pub(crate) fn build<'a>(
    schema: SchemaRef,
    times: Vec<i64>,
    lines: &[&'a str],
    ctx: &RowContext,
    row: impl Fn(&'a str, &mut BTreeMap<String, &'a str>) -> Vec<Option<&'a str>>,
) -> Result<RecordBatch, CoreError> {
    let n = lines.len();
    let fields = &schema.fields()[1..schema.fields().len() - 3];
    let mut columns: Vec<Values> = fields
        .iter()
        .map(|f| Values::new(f.data_type(), parse_time))
        .collect();
    let mut extras: Vec<Option<String>> = Vec::with_capacity(n);
    for line in lines {
        let mut extra = BTreeMap::new();
        let row = row(line, &mut extra);
        debug_assert_eq!(row.len(), fields.len());
        for ((field, column), value) in fields.iter().zip(&mut columns).zip(row) {
            if let (false, Some(value)) = (column.push(value), value) {
                extra.insert(field.name().clone(), value);
            }
        }
        let extra = (!extra.is_empty()).then(|| serde_json::to_string(&extra));
        extras.push(extra.transpose()?);
    }

    let mut arrays: Vec<ArrayRef> = vec![micros_array(times.into_iter().map(Some).collect())];
    arrays.extend(columns.into_iter().map(Values::finish));
    let key = vec![ctx.source_key.as_str(); n];
    arrays.push(Arc::new(StringArray::from(key)));
    arrays.push(micros_array(vec![Some(ctx.ingested_at_us); n]));
    arrays.push(Arc::new(StringArray::from(extras)));
    Ok(RecordBatch::try_new(schema, arrays)?)
}
