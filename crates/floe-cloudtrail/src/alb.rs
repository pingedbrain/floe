//! Access logs of Application Load Balancers. The client writes the values from the request line on.
use arrow_array::RecordBatch;

use crate::error::CoreError;
use crate::lines::{self, known, values};
use crate::parse::{RowContext, Timed, parse_time};
use crate::schema::alb_schema;

/// The fields that have a column.
const FIELDS: usize = 36;
/// The fields before the request line.
const OWN: usize = 12;
/// `time`, which is `event_time`.
const TIME: usize = 1;

/// Whether AWS puts the field in quotes, by position from 0.
fn is_quoted(field: usize) -> bool {
    matches!(field, 12 | 13 | 17..=19 | 22..=28 | 30..=32)
}

/// Every request, with its validated `time` in UTC micros.
pub(crate) fn requests(text: &str) -> impl Iterator<Item = Result<Timed<&str>, CoreError>> {
    lines::lines(text, |line| {
        let time = line.split(' ').nth(TIME).and_then(parse_time);
        let time = time.ok_or("`time` is not a date")?;
        match line.split(' ').nth(OWN) {
            Some(_) => Ok(time),
            None => Err("it ends before the request"),
        }
    })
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
    lines::build(alb_schema(), times, lines, ctx, |line, extra| {
        let found = values(line, FIELDS, is_quoted).unwrap_or_else(|| {
            extra.insert("line".into(), line);
            line.split(' ').take(OWN).collect()
        });
        // Fields that AWS added later.
        for (i, value) in found.iter().enumerate().skip(FIELDS) {
            if let Some(value) = known(value) {
                extra.insert(format!("field_{}", i + 1), value);
            }
        }
        let value = |field: usize| found.get(field).copied().and_then(known);
        [value(0), value(2)]
            .into_iter()
            .chain(address(value(3)))
            .chain(address(value(4)))
            .chain((5..FIELDS).map(value))
            .collect()
    })
}
