//! AWS log files to Arrow: CloudTrail events, GuardDuty findings, VPC Flow Logs, and the logs of
//! Application Load Balancers and AWS WAF. No AWS SDK, no tokio.
mod alb;
mod columns;
mod error;
mod guardduty;
mod parse;
mod schema;
mod source;
mod vpcflow;
mod waf;

pub use error::CoreError;
pub use parse::{
    RowContext, day_label, event_day, gunzip, parse_cloudtrail, parse_cloudtrail_by_day,
    unzipped_size,
};
pub use schema::{alb_schema, cloudtrail_schema, guardduty_schema, vpcflow_schema, waf_schema};
pub use source::Source;
