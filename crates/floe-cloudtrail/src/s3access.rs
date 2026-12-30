//! S3 server access logs. The client writes the request URI, the referer and the user agent, and S3 leaves
//! the quotes in them as they are.
use arrow_array::RecordBatch;
use chrono::DateTime;

use crate::error::CoreError;
use crate::lines::{self, known, values};
use crate::parse::{RowContext, Timed};
use crate::schema::s3access_schema;

/// The fields after the time that have a column.
const FIELDS: usize = 24;
/// The ones before the request URI.
const OWN: usize = 5;

/// Whether S3 puts the field in quotes, by position from 0 after the time.
fn is_quoted(field: usize) -> bool {
    matches!(field, 5 | 12 | 13)
}

/// The owner of the bucket, the bucket, the time, and the rest of the line.
fn split(line: &str) -> Option<(&str, &str, &str, &str)> {
    let (owner, rest) = line.split_once(' ')?;
    let (bucket, rest) = rest.split_once(" [")?;
    let (time, rest) = rest.split_once("] ")?;
    Some((owner, bucket, time, rest))
}

/// Every request, with its validated time in UTC micros.
pub(crate) fn requests(text: &str) -> impl Iterator<Item = Result<Timed<&str>, CoreError>> {
    lines::lines(text, |line| {
        let (_, _, time, rest) = split(line).ok_or("it is not a server access log")?;
        let time = DateTime::parse_from_str(time, "%d/%b/%Y:%H:%M:%S %z");
        let time = time.map_err(|_| "its time is not a date")?;
        match rest.split(' ').nth(OWN) {
            Some(_) => Ok(time.timestamp_micros()),
            None => Err("it ends before the request"),
        }
    })
}

pub(crate) fn build(
    times: Vec<i64>,
    lines: &[&str],
    ctx: &RowContext,
) -> Result<RecordBatch, CoreError> {
    lines::build(s3access_schema(), times, lines, ctx, |line, extra| {
        // `requests` has checked that it splits.
        let (owner, bucket, _, rest) = split(line).unwrap_or_default();
        let found = values(rest, FIELDS, is_quoted).unwrap_or_else(|| {
            extra.insert("line".into(), line);
            rest.split(' ').take(OWN).collect()
        });
        // Fields that AWS added later. The owner, the bucket and the time are the first three.
        for (i, value) in found.iter().enumerate().skip(FIELDS) {
            if let Some(value) = known(value) {
                extra.insert(format!("field_{}", i + 4), value);
            }
        }
        let value = |field: usize| found.get(field).copied().and_then(known);
        [known(owner), known(bucket)]
            .into_iter()
            .chain((0..FIELDS).map(value))
            .collect()
    })
}
