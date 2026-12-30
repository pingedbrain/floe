use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int32Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array, RecordBatch};
use floe_cloudtrail::RowContext;

pub fn ctx() -> RowContext {
    RowContext {
        source_key: "k".into(),
        ingested_at_us: 7,
    }
}

/// Any column as text, None for NULL.
pub fn value(batch: &RecordBatch, column: &str, row: usize) -> Option<String> {
    let values = batch.column_by_name(column).unwrap();
    if values.is_null(row) {
        return None;
    }
    use arrow_schema::DataType::*;
    Some(match values.data_type() {
        Int32 => values.as_primitive::<Int32Type>().value(row).to_string(),
        Int64 => values.as_primitive::<Int64Type>().value(row).to_string(),
        Float64 => values.as_primitive::<Float64Type>().value(row).to_string(),
        Timestamp(..) => values
            .as_primitive::<TimestampMicrosecondType>()
            .value(row)
            .to_string(),
        _ => values.as_string::<i32>().value(row).to_string(),
    })
}
