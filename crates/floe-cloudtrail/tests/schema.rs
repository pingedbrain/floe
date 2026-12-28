use arrow_schema::{DataType, Field};
use floe_cloudtrail::cloudtrail_schema;

fn collect_ids(f: &Field, out: &mut Vec<i32>) {
    let id = f
        .metadata()
        .get("PARQUET:field_id")
        .expect("every field has a field id")
        .parse::<i32>()
        .unwrap();
    out.push(id);
    match f.data_type() {
        DataType::Struct(children) => children.iter().for_each(|c| collect_ids(c, out)),
        DataType::List(elem) => collect_ids(elem, out),
        _ => {}
    }
}

#[test]
fn field_ids_completos_y_unicos() {
    let schema = cloudtrail_schema();
    let mut ids = Vec::new();
    schema
        .fields()
        .iter()
        .for_each(|f| collect_ids(f, &mut ids));

    let mut sorted = ids.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), ids.len(), "duplicate field ids");

    // Ids per design.md §3; 108 and 109 are not assigned.
    let expected: Vec<i32> = (1..=26)
        .chain((100..=107).chain(110..=118))
        .chain(140..=143)
        .chain(150..=152)
        .collect();
    assert_eq!(sorted, expected);
}

/// docs/table.md is what people build on: a column that is not there, or is not there with its type, is a
/// broken promise.
#[test]
fn every_column_is_documented_with_its_type() {
    let doc = include_str!("../../../docs/table.md");
    for f in cloudtrail_schema().fields() {
        let ty = match f.data_type() {
            DataType::Utf8 => "string",
            DataType::Boolean => "boolean",
            DataType::Timestamp(..) => "timestamp",
            DataType::Struct(_) => "struct",
            DataType::List(_) => "array of struct",
            other => panic!("{other} has no name in the document"),
        };
        let row = format!("| `{}` | {ty}", f.name());
        assert!(doc.contains(&row), "docs/table.md has no row {row}");
    }
}
