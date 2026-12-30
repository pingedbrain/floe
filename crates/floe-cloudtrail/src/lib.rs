//! AWS log files to Arrow: CloudTrail events, GuardDuty findings, VPC Flow Logs, DNS queries, and the logs of
//! Application Load Balancers, AWS WAF and S3 buckets. No AWS SDK, no tokio.
mod alb;
mod columns;
mod dns;
mod error;
mod guardduty;
mod lines;
mod parse;
mod s3access;
mod schema;
mod source;
mod vpcflow;
mod waf;

pub use error::CoreError;
pub use parse::{
    RowContext, day_label, event_day, gunzip, parse_cloudtrail, parse_cloudtrail_by_day,
    unzipped_size,
};
pub use schema::{
    alb_schema, cloudtrail_schema, dns_schema, guardduty_schema, s3access_schema, vpcflow_schema,
    waf_schema,
};
pub use source::Source;
