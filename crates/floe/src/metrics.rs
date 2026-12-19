//! Counters as JSON lines on stdout (Lambda ships stdout to CloudWatch Logs), one line per value.
//! With `FLOE_CUSTOM_METRICS=true` the same line also carries the Embedded Metric Format header,
//! which makes CloudWatch publish it as a custom metric. Those are billed per metric and month.

/// One value: `name` = `value` under the `reason` label. `emf` adds the custom-metric header.
pub fn line(emf: bool, name: &str, reason: &str, value: f64, unit: &str) -> String {
    let mut line = serde_json::json!({ "reason": reason });
    line[name] = serde_json::json!(value);
    if emf {
        line["_aws"] = serde_json::json!({
            "Timestamp": chrono::Utc::now().timestamp_millis(),
            "CloudWatchMetrics": [{
                "Namespace": "Floe",
                "Dimensions": [["reason"]],
                "Metrics": [{ "Name": name, "Unit": unit }]
            }]
        });
    }
    line.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(emf: bool) -> serde_json::Value {
        serde_json::from_str(&line(emf, "BatchCommitMs", "batch", 42.0, "Milliseconds")).unwrap()
    }

    #[test]
    fn plain_line_has_the_value_and_no_custom_metric() {
        assert_eq!(
            parsed(false),
            serde_json::json!({ "reason": "batch", "BatchCommitMs": 42.0 })
        );
    }

    #[test]
    fn emf_line_is_the_plain_line_plus_the_metric_header() {
        let mut v = parsed(true);
        let aws = v.as_object_mut().unwrap().remove("_aws").unwrap();
        assert_eq!(v, parsed(false));
        // CloudWatch drops EMF lines without a timestamp.
        assert!(aws["Timestamp"].as_i64().unwrap() > 1_700_000_000_000);
        assert_eq!(
            aws["CloudWatchMetrics"][0],
            serde_json::json!({
                "Namespace": "Floe",
                "Dimensions": [["reason"]],
                "Metrics": [{ "Name": "BatchCommitMs", "Unit": "Milliseconds" }]
            })
        );
    }
}
