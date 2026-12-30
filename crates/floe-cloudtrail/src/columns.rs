//! Columns filled from text, for the logs that are not JSON.
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_array::builder::{Float64Builder, Int32Builder, Int64Builder, StringBuilder};
use arrow_schema::DataType;

use crate::parse::micros_array;

pub(crate) enum Values {
    Text(StringBuilder),
    Int(Int32Builder),
    Long(Int64Builder),
    Double(Float64Builder),
    Time(Vec<Option<i64>>, fn(&str) -> Option<i64>),
}

impl Values {
    /// `time` reads the times of this source, as UTC micros.
    pub(crate) fn new(data_type: &DataType, time: fn(&str) -> Option<i64>) -> Self {
        match data_type {
            DataType::Int32 => Self::Int(Int32Builder::new()),
            DataType::Int64 => Self::Long(Int64Builder::new()),
            DataType::Float64 => Self::Double(Float64Builder::new()),
            DataType::Timestamp(..) => Self::Time(Vec::new(), time),
            _ => Self::Text(StringBuilder::new()),
        }
    }

    /// False when the column cannot hold the value: then it is NULL.
    pub(crate) fn push(&mut self, value: Option<&str>) -> bool {
        fn number<T>(value: Option<&str>, parse: impl Fn(&str) -> Option<T>) -> (Option<T>, bool) {
            let number = value.and_then(parse);
            let fits = value.is_none() || number.is_some();
            (number, fits)
        }
        match self {
            Self::Text(column) => {
                column.append_option(value);
                true
            }
            Self::Int(column) => {
                let (number, fits) = number(value, |v| v.parse().ok());
                column.append_option(number);
                fits
            }
            Self::Long(column) => {
                let (number, fits) = number(value, |v| v.parse().ok());
                column.append_option(number);
                fits
            }
            Self::Double(column) => {
                let (number, fits) = number(value, |v| v.parse().ok());
                column.append_option(number);
                fits
            }
            Self::Time(column, parse) => {
                let (time, fits) = number(value, *parse);
                column.push(time);
                fits
            }
        }
    }

    pub(crate) fn finish(self) -> ArrayRef {
        match self {
            Self::Text(mut column) => Arc::new(column.finish()),
            Self::Int(mut column) => Arc::new(column.finish()),
            Self::Long(mut column) => Arc::new(column.finish()),
            Self::Double(mut column) => Arc::new(column.finish()),
            Self::Time(column, _) => micros_array(column),
        }
    }
}
