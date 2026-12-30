//! AWS log files to Arrow: CloudTrail events, GuardDuty findings and VPC Flow Logs. No AWS SDK, no tokio.
mod error;
mod guardduty;
mod parse;
mod schema;
mod source;
mod vpcflow;

pub use error::CoreError;
pub use parse::{
    RowContext, day_label, event_day, gunzip, parse_cloudtrail, parse_cloudtrail_by_day,
    unzipped_size,
};
pub use schema::{cloudtrail_schema, guardduty_schema, vpcflow_schema};
pub use source::Source;
