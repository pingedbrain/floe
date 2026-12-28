//! AWS log files to Arrow: CloudTrail events and GuardDuty findings. No AWS SDK, no tokio.
mod error;
mod guardduty;
mod parse;
mod schema;
mod source;

pub use error::CoreError;
pub use parse::{
    RowContext, day_label, event_day, gunzip, parse_cloudtrail, parse_cloudtrail_by_day,
    unzipped_size,
};
pub use schema::{cloudtrail_schema, guardduty_schema};
pub use source::Source;
