//! VPC Flow Logs in plain text: a first line with the names of the fields, which each flow log chooses
//! and orders as it likes, and a line per record. A `-` means that there is no value.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::{Int32Builder, Int64Builder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch, StringArray, new_null_array};
use arrow_schema::DataType;

use crate::error::CoreError;
use crate::parse::{RowContext, Timed, micros_array};
use crate::schema::vpcflow_schema;

/// The first line: what each value of a record is.
pub(crate) struct Header<'a>(Vec<&'a str>);

fn invalid(what: String) -> CoreError {
    CoreError::InvalidRecord(what)
}

fn seconds_to_micros(value: &str) -> Option<i64> {
    value.parse::<i64>().ok()?.checked_mul(1_000_000)
}

/// The fields of the file and its records, each one with its validated `start` in UTC micros.
pub(crate) fn flows(
    file: &[u8],
) -> Result<
    (
        Header<'_>,
        impl Iterator<Item = Result<Timed<&str>, CoreError>>,
    ),
    CoreError,
> {
    let text = std::str::from_utf8(file).map_err(|e| invalid(format!("not text: {e}")))?;
    let mut lines = text.lines();
    let names: Vec<&str> = lines.next().unwrap_or_default().split(' ').collect();
    let count = names.len();
    let start = names.iter().position(|name| *name == "start");
    if start.is_none() && !text.is_empty() {
        return Err(invalid(
            "the flow log has no `start` field, and floe needs it: add it to the log format".into(),
        ));
    }
    let start = start.unwrap_or_default();
    let records = lines.enumerate().map(move |(i, line)| {
        let line_number = i + 2;
        let found = line.split(' ').count();
        if found != count {
            return Err(invalid(format!(
                "line {line_number} has {found} values, and the first line names {count}"
            )));
        }
        let time = line.split(' ').nth(start).and_then(seconds_to_micros);
        let time =
            time.ok_or_else(|| invalid(format!("line {line_number}: `start` is not a time")))?;
        Ok((time, line))
    });
    Ok((Header(names), records))
}

/// AWS's name for a column.
fn aws_name(column: &str) -> String {
    match column {
        "end_time" => "end".into(),
        "aws_region" => "region".into(),
        other => other.replace('_', "-"),
    }
}

enum Values {
    Text(StringBuilder),
    Int(Int32Builder),
    Long(Int64Builder),
    Time(Vec<Option<i64>>),
}

impl Values {
    fn new(data_type: &DataType) -> Self {
        match data_type {
            DataType::Int32 => Self::Int(Int32Builder::new()),
            DataType::Int64 => Self::Long(Int64Builder::new()),
            DataType::Timestamp(..) => Self::Time(Vec::new()),
            _ => Self::Text(StringBuilder::new()),
        }
    }

    /// False when the column cannot hold the value: then it is NULL.
    fn push(&mut self, value: Option<&str>) -> bool {
        fn number<T>(value: Option<&str>, parse: impl Fn(&str) -> Option<T>) -> (Option<T>, bool) {
            let number = value.and_then(parse);
            let fits = value.is_none() || number.is_some();
            (number, fits)
        }
        match self {
            Self::Text(column) => {
                column.append_option(value);
                true
            }
            Self::Int(column) => {
                let (number, fits) = number(value, |v| v.parse().ok());
                column.append_option(number);
                fits
            }
            Self::Long(column) => {
                let (number, fits) = number(value, |v| v.parse().ok());
                column.append_option(number);
                fits
            }
            Self::Time(column) => {
                let (time, fits) = number(value, seconds_to_micros);
                column.push(time);
                fits
            }
        }
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::Text(mut column) => Arc::new(column.finish()),
            Self::Int(mut column) => Arc::new(column.finish()),
            Self::Long(mut column) => Arc::new(column.finish()),
            Self::Time(column) => micros_array(column),
        }
    }
}

pub(crate) fn build(
    header: &Header,
    times: Vec<i64>,
    lines: &[&str],
    ctx: &RowContext,
) -> Result<RecordBatch, CoreError> {
    let schema = vpcflow_schema();
    let n = lines.len();
    // The values of a line, in its order: the column that takes each one, if any does.
    let mut columns: Vec<Option<(&str, Values)>> = Vec::with_capacity(header.0.len());
    for (i, name) in header.0.iter().enumerate() {
        let repeated = header.0[..i].contains(name);
        let field = schema.fields().iter().find(|f| aws_name(f.name()) == *name);
        columns.push(
            field
                .filter(|_| !repeated)
                .map(|f| (f.name().as_str(), Values::new(f.data_type()))),
        );
    }
    let mut extras: Vec<Option<String>> = Vec::with_capacity(n);
    for line in lines {
        let mut extra = BTreeMap::new();
        for ((name, column), value) in header.0.iter().zip(&mut columns).zip(line.split(' ')) {
            let known = Some(value).filter(|v| *v != "-");
            let kept = match column {
                Some((_, values)) => values.push(known),
                // `start` is `event_time`.
                None => *name == "start",
            };
            if let (false, Some(value)) = (kept, known) {
                extra.insert(*name, value);
            }
        }
        let extra = (!extra.is_empty()).then(|| serde_json::to_string(&extra));
        extras.push(extra.transpose()?);
    }

    let mut arrays: BTreeMap<&str, ArrayRef> = BTreeMap::new();
    for (name, values) in columns.into_iter().flatten() {
        arrays.insert(name, values.finish());
    }
    arrays.insert(
        "event_time",
        micros_array(times.into_iter().map(Some).collect()),
    );
    arrays.insert(
        "_floe_source_key",
        Arc::new(StringArray::from(vec![ctx.source_key.as_str(); n])),
    );
    arrays.insert(
        "_floe_ingested_at",
        micros_array(vec![Some(ctx.ingested_at_us); n]),
    );
    arrays.insert("_floe_extra", Arc::new(StringArray::from(extras)));
    let columns = schema.fields().iter().map(|f| {
        let array = arrays.remove(f.name().as_str());
        array.unwrap_or_else(|| new_null_array(f.data_type(), n))
    });
    let columns = columns.collect();
    Ok(RecordBatch::try_new(schema.clone(), columns)?)
}
