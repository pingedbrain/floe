//! S3 key decoding and source routing (PROCESS vs SKIP by path segment).

use floe_cloudtrail::Source;
use percent_encoding::percent_decode_str;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyClass {
    Ingest,
    SkipDigest,
    SkipInsight,
    SkipOther,
}

/// S3 event keys are URL-encoded (`+` is a space, then percent-encoding).
pub fn decode_key(raw: &str) -> String {
    let plus_as_space = raw.replace('+', " ");
    percent_decode_str(&plus_as_space)
        .decode_utf8_lossy()
        .into_owned()
}

/// Classifies by whole path segment, never by substring.
pub fn classify(source: Source, key: &str) -> KeyClass {
    let segments: Vec<&str> = key.split('/').collect();
    if segments.contains(&"CloudTrail-Digest") {
        KeyClass::SkipDigest
    } else if segments.contains(&"CloudTrail-Insight") {
        KeyClass::SkipInsight
    } else if source.owns(key) {
        KeyClass::Ingest
    } else {
        KeyClass::SkipOther
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PREFIX: &str = "AWSLogs/123456789012";

    #[test]
    fn cloudtrail_file_is_ingested() {
        let key = format!("{PREFIX}/CloudTrail/us-east-1/2026/12/17/x.json.gz");
        assert_eq!(classify(Source::CloudTrail, &key), KeyClass::Ingest);
    }

    #[test]
    fn digest_is_skipped_as_digest() {
        let key = format!("{PREFIX}/CloudTrail-Digest/us-east-1/2026/12/17/x.json.gz");
        assert_eq!(classify(Source::CloudTrail, &key), KeyClass::SkipDigest);
    }

    #[test]
    fn insight_is_skipped_as_insight() {
        let key = format!("{PREFIX}/CloudTrail-Insight/us-east-1/2026/12/17/x.json.gz");
        assert_eq!(classify(Source::CloudTrail, &key), KeyClass::SkipInsight);
    }

    #[test]
    fn substring_is_not_a_segment() {
        let key = format!("{PREFIX}/CloudTrail/us-east-1/2026/12/17/Insights-backup.json.gz");
        assert_eq!(classify(Source::CloudTrail, &key), KeyClass::Ingest);
    }

    #[test]
    fn non_cloudtrail_key_is_skipped_as_other() {
        assert_eq!(
            classify(Source::CloudTrail, "data/otro/x.json.gz"),
            KeyClass::SkipOther
        );
    }

    #[test]
    fn cloudtrail_without_json_gz_is_skipped_as_other() {
        let key = format!("{PREFIX}/CloudTrail/us-east-1/2026/12/17/x.json");
        assert_eq!(classify(Source::CloudTrail, &key), KeyClass::SkipOther);
    }

    #[test]
    fn organization_trail_file_is_ingested() {
        let key = "AWSLogs/o-exampleorg/123456789012/CloudTrail/us-east-1/2026/12/17/x.json.gz";
        assert_eq!(classify(Source::CloudTrail, key), KeyClass::Ingest);
    }

    #[test]
    fn organization_trail_digest_and_insight_are_skipped() {
        let base = "AWSLogs/o-exampleorg/123456789012";
        assert_eq!(
            classify(
                Source::CloudTrail,
                &format!("{base}/CloudTrail-Digest/us-east-1/2026/12/17/x.json.gz")
            ),
            KeyClass::SkipDigest
        );
        assert_eq!(
            classify(
                Source::CloudTrail,
                &format!("{base}/CloudTrail-Insight/us-east-1/2026/12/17/x.json.gz")
            ),
            KeyClass::SkipInsight
        );
    }

    #[test]
    fn organization_account_folder_named_cloudtrail_is_not_a_segment_match() {
        // The org id or an account can never be read as the CloudTrail segment.
        let key = "AWSLogs/o-exampleorg/CloudTrail-Backup/x.json.gz";
        assert_eq!(classify(Source::CloudTrail, key), KeyClass::SkipOther);
    }

    #[test]
    fn key_is_decoded_before_classifying_and_fetching() {
        let raw = format!("{PREFIX}/CloudTrail/us-east-1/2026/12/17/a+b%3Ac.json.gz");
        let decoded = decode_key(&raw);
        assert_eq!(
            decoded,
            format!("{PREFIX}/CloudTrail/us-east-1/2026/12/17/a b:c.json.gz")
        );
        assert_eq!(classify(Source::CloudTrail, &decoded), KeyClass::Ingest);
    }

    #[test]
    fn each_source_takes_only_its_own_files() {
        let finding = format!("{PREFIX}/GuardDuty/us-east-1/2026/12/28/a.jsonl.gz");
        let events = format!("{PREFIX}/CloudTrail/us-east-1/2026/12/28/a.json.gz");
        assert_eq!(classify(Source::GuardDuty, &finding), KeyClass::Ingest);
        assert_eq!(classify(Source::GuardDuty, &events), KeyClass::SkipOther);
        assert_eq!(classify(Source::CloudTrail, &finding), KeyClass::SkipOther);
        // GuardDuty writes this empty object when the export is set up.
        assert_eq!(classify(Source::GuardDuty, "AWSLogs/"), KeyClass::SkipOther);

        // Also with a folder per hour. The other format, Parquet, is not read.
        let flows = format!("{PREFIX}/vpcflowlogs/us-east-1/2026/12/30");
        for (file, class) in [
            ("a.log.gz", KeyClass::Ingest),
            ("14/a.log.gz", KeyClass::Ingest),
            ("a.log.parquet", KeyClass::SkipOther),
        ] {
            let key = format!("{flows}/{file}");
            assert_eq!(classify(Source::VpcFlow, &key), class, "{file}");
        }
    }

    #[test]
    fn only_the_access_logs_of_an_alb_are_ingested() {
        let day = format!("{PREFIX}/elasticloadbalancing/us-east-2/2026/12/30");
        let name = "123456789012_elasticloadbalancing_us-east-2";
        let rest = "1234567890abcdef_20261230T2340Z_10.0.0.1_20sg8hgm.log.gz";
        for (file, class) in [
            (format!("{name}_app.web.{rest}"), KeyClass::Ingest),
            (format!("{name}_net.web.{rest}"), KeyClass::SkipOther),
            (
                format!("conn_log_{name}_app.web.{rest}"),
                KeyClass::SkipOther,
            ),
            (
                format!("health_check_log_{name}_app.web.{rest}"),
                KeyClass::SkipOther,
            ),
            // A Classic Load Balancer.
            (
                format!("{name}_web_20261230T2340Z_10.0.0.1_20sg8hgm.log"),
                KeyClass::SkipOther,
            ),
        ] {
            assert_eq!(
                classify(Source::Alb, &format!("{day}/{file}")),
                class,
                "{file}"
            );
        }
        let test_file = format!("{PREFIX}/ELBAccessLogTestFile");
        assert_eq!(classify(Source::Alb, &test_file), KeyClass::SkipOther);
    }

    #[test]
    fn waf_logs_are_ingested() {
        let key = format!(
            "{PREFIX}/WAFLogs/us-east-1/TEST-WEBACL/2026/12/30/22/10/123456789012_waflogs_us-east-1_TEST-WEBACL_20261230T2210Z_e0ca43b5.log.gz"
        );
        assert_eq!(classify(Source::Waf, &key), KeyClass::Ingest);
        assert_eq!(classify(Source::Alb, &key), KeyClass::SkipOther);
    }

    #[test]
    fn dns_logs_are_ingested() {
        let key =
            format!("{PREFIX}/vpcdnsquerylogs/vpc-1/2026/12/30/vpc-1_vpcdnsquerylogs_a.log.gz");
        assert_eq!(classify(Source::Dns, &key), KeyClass::Ingest);
        assert_eq!(classify(Source::VpcFlow, &key), KeyClass::SkipOther);
    }

    #[test]
    fn s3_access_logs_are_told_by_their_day_and_name() {
        let name = "2026-12-30-18-05-12-0A1B2C3D4E5F6789";
        for (key, class) in [
            (
                format!("{PREFIX}/us-east-2/web/2026/12/30/{name}"),
                KeyClass::Ingest,
            ),
            (
                format!("any/123456789012/us-east-2/web/2026/12/30/{name}"),
                KeyClass::Ingest,
            ),
            // Without a folder per day.
            (format!("logs/{name}"), KeyClass::SkipOther),
            (
                format!("{PREFIX}/us-east-2/web/2026/12/29/{name}"),
                KeyClass::SkipOther,
            ),
            (
                format!("{PREFIX}/us-east-2/web/2026/12/30/{name}.gz"),
                KeyClass::SkipOther,
            ),
            (
                format!("{PREFIX}/CloudTrail/us-east-1/2026/12/30/a.json.gz"),
                KeyClass::SkipOther,
            ),
        ] {
            assert_eq!(classify(Source::S3Access, &key), class, "{key}");
        }
    }
}
