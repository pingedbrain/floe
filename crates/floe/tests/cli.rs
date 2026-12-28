//! The released binary run by hand, without Lambda or AWS around it.
use std::process::Command;

fn floe(arg: &str) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_floe"))
        .arg(arg)
        .output()
        .unwrap();
    let text = [out.stdout, out.stderr].concat();
    (
        out.status.success(),
        String::from_utf8_lossy(&text).into_owned(),
    )
}

#[test]
fn arguments_go_to_the_cli_and_not_to_the_lambda() {
    let (ok, text) = floe("--help");
    assert!(ok && text.contains("backfill"), "{text}");
    let (ok, text) = floe("--version");
    assert!(ok && text.contains(env!("CARGO_PKG_VERSION")), "{text}");
    let (ok, text) = floe("backfil");
    assert!(!ok && text.contains("Usage: floe"), "{text}");
}
