use std::str::FromStr;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;

use crate::error::CoreError;
use crate::parse::{RowContext, build, by_day, records};
use crate::schema::{
    alb_schema, cloudtrail_schema, dns_schema, guardduty_schema, s3access_schema, vpcflow_schema,
    waf_schema,
};
use crate::vpcflow;
use crate::{alb, dns, guardduty, s3access, waf};

/// An AWS log that floe knows how to read. Each one has a table of its own.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Source {
    #[default]
    CloudTrail,
    GuardDuty,
    /// VPC Flow Logs in plain text, their default format.
    VpcFlow,
    /// Access logs of Application Load Balancers.
    Alb,
    /// AWS WAF logs.
    Waf,
    /// Route 53 Resolver query logs.
    Dns,
    /// S3 server access logs, with a folder per day (`PartitionedPrefix`).
    S3Access,
}

impl FromStr for Source {
    type Err = String;

    fn from_str(name: &str) -> Result<Self, String> {
        match name {
            "cloudtrail" => Ok(Self::CloudTrail),
            "guardduty" => Ok(Self::GuardDuty),
            "vpcflow" => Ok(Self::VpcFlow),
            "alb" => Ok(Self::Alb),
            "waf" => Ok(Self::Waf),
            "dns" => Ok(Self::Dns),
            "s3access" => Ok(Self::S3Access),
            other => Err(format!(
                "must be cloudtrail, guardduty, vpcflow, alb, waf, dns or s3access, got {other}"
            )),
        }
    }
}

impl Source {
    /// The folder of its files in the bucket: `AWSLogs/<account>/<folder>/<region>/YYYY/MM/DD/`. WAF has the
    /// name of the web ACL after the region: `folder_per_name`. S3 access logs have no folder of their own:
    /// `<prefix><account>/<region>/<bucket>/YYYY/MM/DD/`.
    pub fn folder(self) -> &'static str {
        match self {
            Self::CloudTrail => "CloudTrail",
            Self::GuardDuty => "GuardDuty",
            Self::VpcFlow => "vpcflowlogs",
            Self::Alb => "elasticloadbalancing",
            Self::Waf => "WAFLogs",
            // The VPC is in the place of the region.
            Self::Dns => "vpcdnsquerylogs",
            Self::S3Access => "",
        }
    }

    /// Whether the days are one folder deeper, under the name of what wrote the logs.
    pub fn folder_per_name(self) -> bool {
        self == Self::Waf
    }

    /// Whether an object is one of its files, by whole path segments, never by substring.
    pub fn owns(self, key: &str) -> bool {
        let segments: Vec<&str> = key.split('/').collect();
        let name = segments.last().copied().unwrap_or_default();
        let in_folder = segments.contains(&self.folder());
        match self {
            Self::CloudTrail => in_folder && name.ends_with(".json.gz"),
            Self::GuardDuty => in_folder && name.ends_with(".jsonl.gz"),
            Self::VpcFlow | Self::Waf | Self::Dns => in_folder && name.ends_with(".log.gz"),
            // The same folder has the logs of Network Load Balancers (`_net.`), and the connection and health
            // check logs, which say so before the account: `conn_log_`, `health_check_log_`.
            Self::Alb => {
                in_folder
                    && name.ends_with(".log.gz")
                    && name.contains("_app.")
                    && name.starts_with(|c: char| c.is_ascii_digit())
            }
            // `<account>/<region>/<bucket>/2026/12/30/2026-12-30-18-05-12-<letters and digits>`
            Self::S3Access => match segments.as_slice() {
                [.., account, _, _, year, month, day, name] => {
                    let date = format!("{year}-{month}-{day}-");
                    account.len() == 12
                        && date.len() == 11
                        && name
                            .strip_prefix(&date)
                            .is_some_and(|rest| rest.len() > 9 && !rest.contains('.'))
                }
                _ => false,
            },
        }
    }

    /// Whether its files are gzip. The others are text as it is.
    pub fn is_gzip(self) -> bool {
        self != Self::S3Access
    }

    pub fn default_table(self) -> &'static str {
        match self {
            Self::CloudTrail => "cloudtrail",
            Self::GuardDuty => "guardduty",
            Self::VpcFlow => "vpcflow",
            Self::Alb => "alb",
            Self::Waf => "waf",
            Self::Dns => "dns",
            Self::S3Access => "s3access",
        }
    }

    /// Every schema has `event_time`, never NULL: the time that `parse_by_day` splits by.
    pub fn schema(self) -> SchemaRef {
        match self {
            Self::CloudTrail => cloudtrail_schema(),
            Self::GuardDuty => guardduty_schema(),
            Self::VpcFlow => vpcflow_schema(),
            Self::Alb => alb_schema(),
            Self::Waf => waf_schema(),
            Self::Dns => dns_schema(),
            Self::S3Access => s3access_schema(),
        }
    }

    /// One row per event of an unzipped file, in order.
    pub fn parse(self, file: &[u8], ctx: &RowContext) -> Result<RecordBatch, CoreError> {
        match self {
            Self::CloudTrail => {
                let (times, rows) = records(file)?.collect::<Result<(Vec<_>, Vec<_>), _>>()?;
                build(times, &rows, ctx)
            }
            Self::GuardDuty => {
                let findings = guardduty::findings(file)?;
                let (times, rows) = findings.collect::<Result<(Vec<_>, Vec<_>), _>>()?;
                guardduty::build(times, &rows, ctx)
            }
            Self::VpcFlow => {
                let (header, flows) = vpcflow::flows(file)?;
                let (times, rows) = flows.collect::<Result<(Vec<_>, Vec<_>), _>>()?;
                vpcflow::build(&header, times, &rows, ctx)
            }
            Self::Alb => {
                let text = String::from_utf8_lossy(file);
                let (times, rows) =
                    alb::requests(&text).collect::<Result<(Vec<_>, Vec<_>), _>>()?;
                alb::build(times, &rows, ctx)
            }
            Self::Waf => {
                let text = String::from_utf8_lossy(file);
                let (times, rows) =
                    waf::requests(&text).collect::<Result<(Vec<_>, Vec<_>), _>>()?;
                waf::build(times, &rows, ctx)
            }
            Self::Dns => {
                let text = String::from_utf8_lossy(file);
                let (times, rows) = dns::queries(&text).collect::<Result<(Vec<_>, Vec<_>), _>>()?;
                dns::build(times, &rows, ctx)
            }
            Self::S3Access => {
                let text = String::from_utf8_lossy(file);
                let (times, rows) =
                    s3access::requests(&text).collect::<Result<(Vec<_>, Vec<_>), _>>()?;
                s3access::build(times, &rows, ctx)
            }
        }
    }

    /// One batch per UTC day of `event_time`, ascending by day. Rows keep their order within a day.
    /// No events give no parts.
    pub fn parse_by_day(
        self,
        file: &[u8],
        ctx: &RowContext,
    ) -> Result<Vec<(i32, RecordBatch)>, CoreError> {
        match self {
            Self::CloudTrail => by_day(records(file)?, |times, rows| build(times, rows, ctx)),
            Self::GuardDuty => by_day(guardduty::findings(file)?, |times, rows| {
                guardduty::build(times, rows, ctx)
            }),
            Self::VpcFlow => {
                let (header, flows) = vpcflow::flows(file)?;
                by_day(flows, |times, rows| {
                    vpcflow::build(&header, times, rows, ctx)
                })
            }
            // Clients write part of these logs. A byte that is not text must not stop the file.
            Self::Alb => by_day(
                alb::requests(&String::from_utf8_lossy(file)),
                |times, rows| alb::build(times, rows, ctx),
            ),
            Self::Waf => by_day(
                waf::requests(&String::from_utf8_lossy(file)),
                |times, rows| waf::build(times, rows, ctx),
            ),
            Self::Dns => by_day(
                dns::queries(&String::from_utf8_lossy(file)),
                |times, rows| dns::build(times, rows, ctx),
            ),
            Self::S3Access => by_day(
                s3access::requests(&String::from_utf8_lossy(file)),
                |times, rows| s3access::build(times, rows, ctx),
            ),
        }
    }
}
