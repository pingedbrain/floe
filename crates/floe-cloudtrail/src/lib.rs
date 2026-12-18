//! Pure CloudTrail parsing: no AWS SDK, no tokio.
mod error;
mod parse;
mod schema;

pub use error::CoreError;
pub use parse::{
    RowContext, day_label, event_day, gunzip, parse_cloudtrail, parse_cloudtrail_by_day,
};
pub use schema::cloudtrail_schema;
