use std::str::FromStr;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;

use crate::error::CoreError;
use crate::guardduty;
use crate::parse::{RowContext, build, by_day, records};
use crate::schema::{cloudtrail_schema, guardduty_schema, vpcflow_schema};
use crate::vpcflow;

/// An AWS log that floe knows how to read. Each one has a table of its own.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Source {
    #[default]
    CloudTrail,
    GuardDuty,
    /// VPC Flow Logs in plain text, their default format.
    VpcFlow,
}

impl FromStr for Source {
    type Err = String;

    fn from_str(name: &str) -> Result<Self, String> {
        match name {
            "cloudtrail" => Ok(Self::CloudTrail),
            "guardduty" => Ok(Self::GuardDuty),
            "vpcflow" => Ok(Self::VpcFlow),
            other => Err(format!(
                "must be cloudtrail, guardduty or vpcflow, got {other}"
            )),
        }
    }
}

impl Source {
    /// The folder of its files in the bucket: `AWSLogs/<account>/<folder>/<region>/YYYY/MM/DD/`.
    pub fn folder(self) -> &'static str {
        match self {
            Self::CloudTrail => "CloudTrail",
            Self::GuardDuty => "GuardDuty",
            Self::VpcFlow => "vpcflowlogs",
        }
    }

    /// How the names of its files end.
    pub fn extension(self) -> &'static str {
        match self {
            Self::CloudTrail => ".json.gz",
            Self::GuardDuty => ".jsonl.gz",
            Self::VpcFlow => ".log.gz",
        }
    }

    pub fn default_table(self) -> &'static str {
        match self {
            Self::CloudTrail => "cloudtrail",
            Self::GuardDuty => "guardduty",
            Self::VpcFlow => "vpcflow",
        }
    }

    /// Every schema has `event_time`, never NULL: the time that `parse_by_day` splits by.
    pub fn schema(self) -> SchemaRef {
        match self {
            Self::CloudTrail => cloudtrail_schema(),
            Self::GuardDuty => guardduty_schema(),
            Self::VpcFlow => vpcflow_schema(),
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
        }
    }
}
