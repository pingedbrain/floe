use std::str::FromStr;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;

use crate::error::CoreError;
use crate::parse::{RowContext, build, by_day, records};
use crate::schema::{alb_schema, cloudtrail_schema, guardduty_schema, vpcflow_schema, waf_schema};
use crate::vpcflow;
use crate::{alb, guardduty, waf};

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
            other => Err(format!(
                "must be cloudtrail, guardduty, vpcflow, alb or waf, got {other}"
            )),
        }
    }
}

impl Source {
    /// The folder of its files in the bucket: `AWSLogs/<account>/<folder>/<region>/YYYY/MM/DD/`. WAF has the
    /// name of the web ACL after the region: `folder_per_name`.
    pub fn folder(self) -> &'static str {
        match self {
            Self::CloudTrail => "CloudTrail",
            Self::GuardDuty => "GuardDuty",
            Self::VpcFlow => "vpcflowlogs",
            Self::Alb => "elasticloadbalancing",
            Self::Waf => "WAFLogs",
        }
    }

    /// Whether the days are one folder deeper, under the name of what wrote the logs.
    pub fn folder_per_name(self) -> bool {
        self == Self::Waf
    }

    /// Whether a file in its folder is one of its own, by name.
    pub fn owns(self, file_name: &str) -> bool {
        match self {
            Self::CloudTrail => file_name.ends_with(".json.gz"),
            Self::GuardDuty => file_name.ends_with(".jsonl.gz"),
            Self::VpcFlow | Self::Waf => file_name.ends_with(".log.gz"),
            // The same folder has the logs of Network Load Balancers (`_net.`), and the connection and health
            // check logs, which say so before the account: `conn_log_`, `health_check_log_`.
            Self::Alb => {
                file_name.ends_with(".log.gz")
                    && file_name.contains("_app.")
                    && file_name.starts_with(|c: char| c.is_ascii_digit())
            }
        }
    }

    pub fn default_table(self) -> &'static str {
        match self {
            Self::CloudTrail => "cloudtrail",
            Self::GuardDuty => "guardduty",
            Self::VpcFlow => "vpcflow",
            Self::Alb => "alb",
            Self::Waf => "waf",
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
        }
    }
}
