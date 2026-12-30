use std::io::Write;

use arrow_array::{Array, StringArray, cast::AsArray};
use flate2::{Compression, write::GzEncoder};
use floe_cloudtrail::{
    CoreError, RowContext, day_label, gunzip, parse_cloudtrail, parse_cloudtrail_by_day,
    unzipped_size,
};

const THREE_RECORDS: &[u8] = include_bytes!("fixtures/three_records.json");
const EMPTY_RECORDS: &[u8] = include_bytes!("fixtures/empty_records.json");
const NO_RECORDS_KEY: &[u8] = include_bytes!("fixtures/no_records_key.json");

fn gz(bytes: &[u8]) -> Vec<u8> {
    let mut enc = GzEncoder::new(Vec::new(), Compression::default());
    enc.write_all(bytes).unwrap();
    enc.finish().unwrap()
}

fn unzip(file: &[u8]) -> Result<Vec<u8>, CoreError> {
    gunzip(file, unzipped_size(file))
}

fn ctx() -> RowContext {
    RowContext {
        source_key: "AWSLogs/123456789012/CloudTrail/us-east-1/2026/12/17/x.json.gz".into(),
        ingested_at_us: 1_802_000_000_000_000,
    }
}

#[test]
fn archivo_con_varios_records() {
    let json = unzip(&gz(THREE_RECORDS)).unwrap();
    let batch = parse_cloudtrail(&json, &ctx()).unwrap();
    assert_eq!(batch.num_rows(), 3);
    let ids = batch
        .column_by_name("event_id")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let got: Vec<&str> = (0..3).map(|i| ids.value(i)).collect();
    assert_eq!(
        got,
        [
            "a1b2c3d4-0001-4000-8000-000000000001",
            "a1b2c3d4-0002-4000-8000-000000000002",
            "a1b2c3d4-0003-4000-8000-000000000003",
        ]
    );
}

#[test]
fn records_vacio_es_valido() {
    let json = unzip(&gz(EMPTY_RECORDS)).unwrap();
    let batch = parse_cloudtrail(&json, &ctx()).unwrap();
    assert_eq!(batch.num_rows(), 0);
}

#[test]
fn falta_la_clave_records_es_error_de_datos() {
    let json = unzip(&gz(NO_RECORDS_KEY)).unwrap();
    let err = parse_cloudtrail(&json, &ctx()).unwrap_err();
    assert!(matches!(err, CoreError::MissingRecords), "got {err:?}");
}

#[test]
fn entrada_corrupta_es_error_sin_panic() {
    let err = unzip(b"esto no es gzip").unwrap_err();
    assert!(matches!(err, CoreError::Gzip(_)), "got {err:?}");
    let err = parse_cloudtrail(b"{no es json", &ctx()).unwrap_err();
    assert!(matches!(err, CoreError::Json(_)), "got {err:?}");
}

fn one_record(record: &str) -> arrow_array::RecordBatch {
    let json = format!(r#"{{"Records":[{record}]}}"#);
    parse_cloudtrail(json.as_bytes(), &ctx()).unwrap()
}

fn str_col<'a>(batch: &'a arrow_array::RecordBatch, name: &str) -> &'a StringArray {
    batch
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
}

#[test]
fn timestamp_con_sufijo_z_es_utc_en_micros() {
    let batch = one_record(r#"{"eventID":"t-1","eventTime":"2026-12-17T23:59:59Z"}"#);
    let col = batch
        .column_by_name("event_time")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(col.value(0), 1_797_551_999_000_000);
}

#[test]
fn event_time_invalido_es_error_de_datos() {
    let json = r#"{"Records":[{"eventID":"t-2","eventTime":"ayer por la tarde"}]}"#;
    let err = parse_cloudtrail(json.as_bytes(), &ctx()).unwrap_err();
    assert!(matches!(err, CoreError::InvalidRecord(_)), "got {err:?}");
}

#[test]
fn ip_que_es_nombre_dns_se_guarda_tal_cual() {
    let batch = one_record(
        r#"{"eventID":"i-1","eventTime":"2026-12-17T10:00:00Z","sourceIPAddress":"cloudformation.amazonaws.com"}"#,
    );
    assert_eq!(
        str_col(&batch, "source_ip_address").value(0),
        "cloudformation.amazonaws.com"
    );
}

#[test]
fn version_como_string_no_se_convierte() {
    let batch =
        one_record(r#"{"eventID":"v-1","eventTime":"2026-12-17T10:00:00Z","eventVersion":"1.08"}"#);
    assert_eq!(str_col(&batch, "event_version").value(0), "1.08");
}

#[test]
fn json_string_conserva_los_bytes_originales() {
    let raw = r#"{ "b" : 1,  "a":2 }"#;
    let batch = one_record(&format!(
        r#"{{"eventID":"j-1","eventTime":"2026-12-17T10:00:00Z","requestParameters":{raw}}}"#
    ));
    assert_eq!(str_col(&batch, "request_parameters").value(0), raw);
}

#[test]
fn json_string_ausente_y_null_dan_null() {
    let json = r#"{"Records":[
        {"eventID":"n-1","eventTime":"2026-12-17T10:00:00Z"},
        {"eventID":"n-2","eventTime":"2026-12-17T10:00:00Z","responseElements":null}
    ]}"#;
    let batch = parse_cloudtrail(json.as_bytes(), &ctx()).unwrap();
    let col = str_col(&batch, "response_elements");
    assert!(col.is_null(0));
    assert!(col.is_null(1));
}

#[test]
fn json_string_payload_grande_completo() {
    let big = format!(r#"{{"blob":"{}"}}"#, "x".repeat(70_000));
    let batch = one_record(&format!(
        r#"{{"eventID":"g-1","eventTime":"2026-12-17T10:00:00Z","requestParameters":{big}}}"#
    ));
    assert_eq!(str_col(&batch, "request_parameters").value(0), big);
}

fn identity_col<'a>(batch: &'a arrow_array::RecordBatch, name: &str) -> &'a arrow_array::ArrayRef {
    let ui = batch
        .column_by_name("user_identity")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::StructArray>()
        .unwrap();
    ui.column_by_name(name).unwrap()
}

#[test]
fn root_sin_session_context_da_null_sin_error() {
    let batch = one_record(
        r#"{"eventID":"r-1","eventTime":"2026-12-17T10:00:00Z","userIdentity":{"type":"Root","principalId":"123456789012","arn":"arn:aws:iam::123456789012:root","accountId":"123456789012"}}"#,
    );
    let ty = identity_col(&batch, "type")
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ty.value(0), "Root");
    assert!(identity_col(&batch, "session_context").is_null(0));
}

#[test]
fn los_siete_tipos_de_identidad_se_aceptan() {
    let types = [
        "Root",
        "IAMUser",
        "AssumedRole",
        "FederatedUser",
        "AWSService",
        "AWSAccount",
        "WebIdentityUser",
    ];
    for t in types {
        let batch = one_record(&format!(
            r#"{{"eventID":"t-{t}","eventTime":"2026-12-17T10:00:00Z","userIdentity":{{"type":"{t}"}}}}"#
        ));
        let ty = identity_col(&batch, "type")
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(ty.value(0), t);
    }
}

#[test]
fn key_desconocida_dentro_de_user_identity_no_rompe_el_parseo() {
    let batch = one_record(
        r#"{"eventID":"k-1","eventTime":"2026-12-17T10:00:00Z","userIdentity":{"type":"AssumedRole","identityProvider":"accounts.google.com"}}"#,
    );
    let ty = identity_col(&batch, "type")
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ty.value(0), "AssumedRole");
}

#[test]
fn session_context_se_mapea_con_sus_hijos() {
    let batch = one_record(
        r#"{"eventID":"s-1","eventTime":"2026-12-17T10:00:00Z","userIdentity":{"type":"AssumedRole","sessionContext":{"attributes":{"mfaAuthenticated":"true","creationDate":"2026-12-17T09:00:00Z"},"sessionIssuer":{"type":"Role","arn":"arn:aws:iam::123456789012:role/Deploy","userName":"Deploy"}}}}"#,
    );
    let sc = identity_col(&batch, "session_context")
        .as_any()
        .downcast_ref::<arrow_array::StructArray>()
        .unwrap();
    assert!(!sc.is_null(0));
    let issuer = sc
        .column_by_name("session_issuer")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::StructArray>()
        .unwrap();
    let arn = issuer
        .column_by_name("arn")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(arn.value(0), "arn:aws:iam::123456789012:role/Deploy");
    let attrs = sc
        .column_by_name("attributes")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::StructArray>()
        .unwrap();
    let mfa = attrs
        .column_by_name("mfa_authenticated")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(mfa.value(0), "true");
}

#[test]
fn resources_ausente_es_null_y_vacio_es_lista_vacia() {
    let json = r#"{"Records":[
        {"eventID":"res-1","eventTime":"2026-12-17T10:00:00Z"},
        {"eventID":"res-2","eventTime":"2026-12-17T10:00:00Z","resources":[]}
    ]}"#;
    let batch = parse_cloudtrail(json.as_bytes(), &ctx()).unwrap();
    let list = batch
        .column_by_name("resources")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::ListArray>()
        .unwrap();
    assert!(list.is_null(0));
    assert!(!list.is_null(1));
    assert_eq!(list.value(1).len(), 0);
}

#[test]
fn resources_con_elementos_se_mapean_a_struct() {
    let batch = one_record(
        r#"{"eventID":"res-3","eventTime":"2026-12-17T10:00:00Z","resources":[{"ARN":"arn:aws:s3:::example-bucket/a.txt","accountId":"123456789012","type":"AWS::S3::Object"}]}"#,
    );
    let list = batch
        .column_by_name("resources")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::ListArray>()
        .unwrap();
    let elems = list.value(0);
    let elems = elems
        .as_any()
        .downcast_ref::<arrow_array::StructArray>()
        .unwrap();
    let arn = elems
        .column_by_name("arn")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(arn.value(0), "arn:aws:s3:::example-bucket/a.txt");
    let ty = elems
        .column_by_name("type")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ty.value(0), "AWS::S3::Object");
}

fn extra_col(batch: &arrow_array::RecordBatch) -> &StringArray {
    str_col(batch, "_floe_extra")
}

#[test]
fn campo_nuevo_de_nivel_superior_va_a_floe_extra() {
    let batch =
        one_record(r#"{"eventID":"e-1","eventTime":"2026-12-17T10:00:00Z","newField":{"x": 1}}"#);
    assert_eq!(extra_col(&batch).value(0), r#"{"newField":{"x": 1}}"#);
}

#[test]
fn floe_extra_ordena_las_keys_de_forma_estable() {
    let batch =
        one_record(r#"{"eventID":"e-2","eventTime":"2026-12-17T10:00:00Z","zeta":2,"alpha":[1]}"#);
    assert_eq!(extra_col(&batch).value(0), r#"{"alpha":[1],"zeta":2}"#);
}

#[test]
fn sin_campos_desconocidos_floe_extra_es_null() {
    let batch = one_record(
        r#"{"eventID":"e-3","eventTime":"2026-12-17T10:00:00Z","eventName":"GetObject"}"#,
    );
    assert!(extra_col(&batch).is_null(0));
}

/// `_floe_extra` of one event with these top-level fields.
fn extra_of(fields: &str) -> Option<String> {
    let batch = one_record(&format!(
        r#"{{"eventID":"x","eventTime":"2026-12-17T10:00:00Z",{fields}}}"#
    ));
    let col = extra_col(&batch);
    (!col.is_null(0)).then(|| col.value(0).to_string())
}

#[test]
fn unknown_identity_fields_are_kept_where_they_were() {
    // The shapes of the CloudTrail userIdentity reference.
    let extra = extra_of(
        r#""userIdentity":{"type":"IdentityCenterUser","accountId":"123456789012","onBehalfOf":{"userId":"u-1", "identityStoreArn":"arn:x"},"credentialId":"c-1",
           "sessionContext":{"sourceIdentity":"jane","attributes":{"mfaAuthenticated":"true","newAttribute":1},"sessionIssuer":{"type":"Role","newIssuer":true}}}"#,
    );
    assert_eq!(
        extra.unwrap(),
        concat!(
            r#"{"userIdentity":{"credentialId":"c-1","onBehalfOf":{"userId":"u-1", "identityStoreArn":"arn:x"},"#,
            r#""sessionContext":{"attributes":{"newAttribute":1},"sessionIssuer":{"newIssuer":true},"sourceIdentity":"jane"}}}"#
        )
    );
}

#[test]
fn unknown_fields_of_tls_details_and_resources_are_kept() {
    assert_eq!(
        extra_of(
            r#""zeta":1,"tlsDetails":{"tlsVersion":"TLSv1.3","keyExchange":"X25519MLKEM768"}"#
        )
        .unwrap(),
        r#"{"tlsDetails":{"keyExchange":"X25519MLKEM768"},"zeta":1}"#
    );
    // One entry per resource, so the position says which one it belongs to.
    assert_eq!(
        extra_of(
            r#""resources":[{"ARN":"arn:a"},{"type":"AWS::S3::Object","ARNPrefix":"arn:b/"}]"#
        )
        .unwrap(),
        r#"{"resources":[{},{"ARNPrefix":"arn:b/"}]}"#
    );
}

#[test]
fn known_fields_alone_leave_floe_extra_null() {
    let extra = extra_of(
        r#""userIdentity":{"type":"AssumedRole","principalId":"p","arn":"a","accountId":"1","accessKeyId":"k","userName":"u","invokedBy":"i",
           "sessionContext":{"attributes":{"mfaAuthenticated":"false","creationDate":"2026-12-17T09:00:00Z"},"sessionIssuer":{"type":"Role","principalId":"p","arn":"a","accountId":"1","userName":"u"}}},
           "tlsDetails":{"tlsVersion":"v","cipherSuite":"c","clientProvidedHostHeader":"h"},
           "resources":[{"ARN":"a","accountId":"1","type":"t"}]"#,
    );
    assert_eq!(extra, None);
}

#[test]
fn an_odd_session_date_is_null_and_kept_and_does_not_stop_the_file() {
    // The format of an example in the CloudTrail userIdentity reference: not RFC 3339.
    let batch = one_record(
        r#"{"eventID":"d-1","eventTime":"2026-12-17T10:00:00Z","userIdentity":{"sessionContext":{"attributes":{"mfaAuthenticated":"false","creationDate":"20131102T010628Z"}}}}"#,
    );
    let sc = identity_col(&batch, "session_context").as_struct();
    let attributes = sc.column_by_name("attributes").unwrap().as_struct();
    assert!(
        attributes
            .column_by_name("creation_date")
            .unwrap()
            .is_null(0)
    );
    assert_eq!(
        extra_col(&batch).value(0),
        r#"{"userIdentity":{"sessionContext":{"attributes":{"creationDate":"20131102T010628Z"}}}}"#
    );
}

#[test]
fn tls_details_se_mapea_a_struct() {
    let batch = one_record(
        r#"{"eventID":"tls-1","eventTime":"2026-12-17T10:00:00Z","tlsDetails":{"tlsVersion":"TLSv1.3","cipherSuite":"TLS_AES_128_GCM_SHA256","clientProvidedHostHeader":"example-bucket.s3.amazonaws.com"}}"#,
    );
    let tls = batch
        .column_by_name("tls_details")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::StructArray>()
        .unwrap();
    let v = tls
        .column_by_name("tls_version")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(v.value(0), "TLSv1.3");
    let h = tls
        .column_by_name("client_provided_host_header")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(h.value(0), "example-bucket.s3.amazonaws.com");
}

#[test]
fn objeto_con_50_records_da_50_filas() {
    let v: serde_json::Value = serde_json::from_slice(THREE_RECORDS).unwrap();
    let fifty = serde_json::json!({ "Records": vec![v["Records"][0].clone(); 50] });
    let json = serde_json::to_vec(&fifty).unwrap();
    let batch = parse_cloudtrail(&json, &ctx()).unwrap();
    assert_eq!(batch.num_rows(), 50);
}

// Synthetic CloudTrail objects: every value invented, shapes modeled on real CloudTrail logs.
const SYNTHETIC_CLOUDTRAIL_1: &[u8] = include_bytes!("fixtures/synthetic_cloudtrail_1.json");
const SYNTHETIC_CLOUDTRAIL_2: &[u8] = include_bytes!("fixtures/synthetic_cloudtrail_2.json");

fn event_names(batch: &arrow_array::RecordBatch) -> Vec<String> {
    let col = str_col(batch, "event_name");
    (0..col.len()).map(|i| col.value(i).to_string()).collect()
}

#[test]
fn synthetic_cloudtrail_1_parses_every_record_with_real_event_names() {
    let batch = parse_cloudtrail(SYNTHETIC_CLOUDTRAIL_1, &ctx()).unwrap();
    assert_eq!(batch.num_rows(), 35);
    let names = event_names(&batch);
    for expected in [
        "StartQueryExecution",
        "GetCallerIdentity",
        "CreateLogStream",
    ] {
        assert!(names.iter().any(|n| n == expected), "missing {expected}");
    }
}

#[test]
fn synthetic_cloudtrail_2_parses_glue_lineage_and_assume_role() {
    let batch = parse_cloudtrail(SYNTHETIC_CLOUDTRAIL_2, &ctx()).unwrap();
    assert_eq!(batch.num_rows(), 12);
    let names = event_names(&batch);
    assert!(names.iter().any(|n| n == "UpdateLineageNode"));
    assert!(names.iter().any(|n| n == "AssumeRole"));
}

fn timed(id: &str, time: &str) -> String {
    format!(r#"{{"eventID":"{id}","eventTime":"{time}"}}"#)
}

#[test]
fn by_day_splits_a_batch_that_straddles_midnight() {
    let body = format!(
        r#"{{"Records":[{},{},{}]}}"#,
        timed("a", "2026-12-17T23:59:59Z"),
        timed("b", "2026-12-18T00:00:01Z"),
        timed("c", "2026-12-17T10:00:00Z"),
    );
    let parts = parse_cloudtrail_by_day(body.as_bytes(), &ctx()).unwrap();
    let days: Vec<(i32, usize)> = parts.iter().map(|(d, b)| (*d, b.num_rows())).collect();
    assert_eq!(days, vec![(20804, 2), (20805, 1)]);
    assert_eq!(day_label(20804), "2026-12-17");
    let ids: Vec<&str> = str_col(&parts[0].1, "event_id").iter().flatten().collect();
    assert_eq!(ids, vec!["a", "c"], "rows keep their order inside a day");
}

#[test]
fn by_day_of_empty_records_is_no_parts() {
    let parts = parse_cloudtrail_by_day(EMPTY_RECORDS, &ctx()).unwrap();
    assert!(parts.is_empty());
}

#[test]
fn strings_with_escapes_and_unicode_are_decoded() {
    let b = one_record(
        r#"{"eventID":"a","eventTime":"2026-12-17T00:00:00Z","userAgent":"a\"b\\c\u00e9\n","errorMessage":"ñ"}"#,
    );
    assert_eq!(str_col(&b, "user_agent").value(0), "a\"b\\c\u{e9}\n");
    assert_eq!(str_col(&b, "error_message").value(0), "ñ");
}

#[test]
fn extra_key_with_escapes_stays_valid_json() {
    let b =
        one_record(r#"{"eventID":"a","eventTime":"2026-12-17T00:00:00Z","z\"k":[1, 2],"a":null}"#);
    assert_eq!(extra_col(&b).value(0), r#"{"a":null,"z\"k":[1, 2]}"#);
}

#[test]
fn bytes_that_are_not_utf8_are_a_data_error() {
    let json = b"{\"Records\":[{\"eventID\":\"\xff\",\"eventTime\":\"2026-12-17T00:00:00Z\"}]}";
    assert!(matches!(
        parse_cloudtrail(json, &ctx()),
        Err(CoreError::Json(_))
    ));
}

#[test]
fn gunzip_never_gives_more_than_the_size_the_file_declares() {
    let mut bomb = gz(&vec![b' '; 1 << 20]);
    let end = bomb.len() - 4;
    bomb[end..].copy_from_slice(&100u32.to_le_bytes());
    // The decoder also sees the false size, but only after it has unzipped everything.
    let err = unzip(&bomb).unwrap_err().to_string();
    assert!(err.contains("holds more data"), "{err}");
}

#[test]
fn several_gzip_files_in_one_are_all_read() {
    // How AWS writes the access logs of a load balancer.
    let parts = [vec![b'a'; 70_000], b"b\n".to_vec(), vec![b'c'; 300]];
    let file = parts.each_ref().map(|part| gz(part)).concat();
    assert_eq!(unzipped_size(&file), 70_302);
    assert_eq!(unzip(&file).unwrap(), parts.concat());

    let cut = &file[..file.len() - 9];
    assert!(matches!(unzip(cut), Err(CoreError::Gzip(_))));

    // Two CloudTrail files in one are not JSON: an error, and not half the data.
    let two = unzip(&[gz(THREE_RECORDS), gz(EMPTY_RECORDS)].concat()).unwrap();
    assert!(matches!(
        parse_cloudtrail(&two, &ctx()),
        Err(CoreError::Json(_))
    ));
}
