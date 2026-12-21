use std::process::Command;

#[test]
fn inspect_emits_machine_readable_metadata() {
    let output = Command::new(env!("CARGO_BIN_EXE_flowra"))
        .args(["inspect", "../../examples/plugins/mask"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["plugin"]["id"], "org.example.mask");
    assert_eq!(value["form"]["fields"][0]["label"], "脱敏字段");
}

#[test]
fn invalid_invocations_return_failure_without_payload() {
    for args in [
        vec![],
        vec!["inspect", "missing-directory"],
        vec!["run", "foo"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_flowra"))
            .args(args)
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        assert!(!output.stderr.is_empty());
    }
}
