//! S3 server access logs. The client writes the request URI, the referer and the user agent, and S3 leaves
//! the quotes in them as they are. A client must not be able to choose the values of the other columns.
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

/// The quotes of a line where the client wrote none.
const QUOTES: usize = 6;
/// The fields between the request URI and the referer.
const RESULT: usize = 6;
/// The fields after the user agent that every request has had for years, up to the authentication type.
const LAST: usize = 5;

/// The values of a line where the client wrote quotes, and whether the referer and the user agent can be
/// told apart. If not, both are `-`.
///
/// A request URI has no spaces of its own, so the first quote with a space after it ends it. After the user
/// agent nothing has quotes, so the last one ends that. In between, only `" "` separates the two.
fn with_quotes(rest: &str) -> Option<(Vec<&str>, bool)> {
    let (own, rest) = rest.split_once(" \"")?;
    let (uri, rest) = rest.split_once("\" ")?;
    let (client, last) = rest.rsplit_once("\" ")?;
    let mut result = client.splitn(RESULT + 1, ' ');
    let mut values: Vec<&str> = own.split(' ').collect();
    if values.len() != OWN {
        return None;
    }
    values.push(uri);
    values.extend(result.by_ref().take(RESULT));
    let client = result.next()?.strip_prefix('"')?;

    const BETWEEN: &str = "\" \"";
    // Not `matches`, which does not see the ones that overlap.
    let places = client.as_bytes().windows(BETWEEN.len());
    let clear = places.filter(|w| *w == BETWEEN.as_bytes()).count() == 1;
    let (referer, agent) = client
        .split_once(BETWEEN)
        .filter(|_| clear)
        .unwrap_or(("-", "-"));
    values.extend([referer, agent]);

    let before = values.len();
    values.extend(last.split(' '));
    (values.len() - before >= LAST).then_some((values, clear))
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
        let found = match rest.matches('"').count() > QUOTES {
            true => with_quotes(rest),
            false => values(rest, FIELDS, is_quoted).map(|values| (values, true)),
        };
        let (found, clear) = found.unwrap_or_else(|| (rest.split(' ').take(OWN).collect(), false));
        if !clear {
            extra.insert("line".into(), line);
        }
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
