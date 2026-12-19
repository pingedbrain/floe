//! Counters as CloudWatch Embedded Metric Format lines on stdout (Lambda ships stdout to CloudWatch).
//! One line per counted event: the line is both the structured log and the metric.

/// One counter line: `name` = 1 under the `reason` dimension.
pub fn emf_line(name: &str, reason: &str) -> String {
    emf_value(name, reason, 1.0, "Count")
}

/// One metric line: `name` = `value` (`unit`) under the `reason` dimension.
pub fn emf_value(name: &str, reason: &str, value: f64, unit: &str) -> String {
    let mut line = serde_json::json!({
        "_aws": {
            "Timestamp": chrono::Utc::now().timestamp_millis(),
            "CloudWatchMetrics": [{
                "Namespace": "Floe",
                "Dimensions": [["reason"]],
                "Metrics": [{ "Name": name, "Unit": unit }]
            }]
        },
        "reason": reason
    });
    line[name] = serde_json::json!(value);
    line.to_string()
}

pub fn value(name: &str, reason: &str, value: f64, unit: &str) {
    println!("{}", emf_value(name, reason, value, unit));
}

pub fn count(name: &str, reason: &str) {
    println!("{}", emf_line(name, reason));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn emf_value_carries_value_and_unit() {
        let v: serde_json::Value =
            serde_json::from_str(&emf_value("BatchCommitMs", "batch", 42.0, "Milliseconds"))
                .unwrap();
        assert_eq!(
            v["_aws"]["CloudWatchMetrics"][0]["Metrics"][0]["Unit"],
            "Milliseconds"
        );
        assert_eq!(v["BatchCommitMs"], 42.0);
        // CloudWatch drops EMF lines without a timestamp.
        assert!(v["_aws"]["Timestamp"].as_i64().unwrap() > 1_700_000_000_000);
        assert_eq!(v["reason"], "batch");
    }

    #[test]
    fn emf_line_is_a_counter_with_reason_dimension() {
        let v: serde_json::Value =
            serde_json::from_str(&emf_line("SkippedObjects", "digest")).unwrap();
        let m = &v["_aws"]["CloudWatchMetrics"][0];
        assert_eq!(m["Namespace"], "Floe");
        assert_eq!(m["Dimensions"][0][0], "reason");
        assert_eq!(m["Metrics"][0]["Name"], "SkippedObjects");
        assert_eq!(v["SkippedObjects"], 1.0);
        assert_eq!(v["reason"], "digest");
    }
}
