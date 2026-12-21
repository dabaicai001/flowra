use flowra_plugin_api::describe;
use serde_json::{Value, json};

const MASK: &str = include_str!("../../../examples/plugins/mask/plugin.toml");
const MASK_FORM: &str = include_str!("../../../examples/plugins/mask/schema.json");
const MYSQL: &str = include_str!("../../../examples/plugins/mysql/plugin.toml");
const MYSQL_FORM: &str = include_str!("../../../examples/plugins/mysql/schema.json");

fn entry(manifest: &str, schema: &str) -> Value {
    serde_json::to_value(describe(manifest, schema).unwrap()).unwrap()
}

#[test]
fn routes_examples_and_preserves_field_order() {
    let mask = entry(MASK, MASK_FORM);
    assert_eq!(mask["placement"], "operators");
    assert_eq!(mask["form"]["fields"][0]["component"], "column-select");
    assert_eq!(mask["form"]["fields"][1]["default"], 4);
    let source = entry(MYSQL, MYSQL_FORM);
    assert_eq!(source["placement"], "connections");
    assert!(source["form"]["fields"][2].get("default").is_none());
}

#[test]
fn routes_each_remaining_kind() {
    for (kind, placement) in [
        ("sink", "outputs"),
        ("cdc", "sync-sources"),
        ("aggregate", "operators"),
    ] {
        let manifest = MASK.replace("transform", kind);
        assert_eq!(entry(&manifest, MASK_FORM)["placement"], placement);
    }
}

#[test]
fn rejects_incompatible_or_ambiguous_metadata() {
    for invalid in [
        MASK.replace("sdk_version = 1", "sdk_version = 2"),
        MASK.replace("org.example.mask", "../mask"),
        MASK.replace("0.1.0", "latest"),
        MASK.replace("transform", "unknown"),
        format!("{MASK}\nscript = 'unexpected'"),
    ] {
        assert!(describe(&invalid, MASK_FORM).is_err());
    }
}

#[test]
fn rejects_duplicate_keys_and_unsupported_controls() {
    for form in [
        MASK_FORM.replace("suffix", "column"),
        MASK_FORM.replace("number", "iframe"),
        MASK_FORM.replace("suffix", "__proto__"),
        MASK_FORM.replace("suffix", "bad-key"),
    ] {
        assert!(describe(MASK, &form).is_err());
    }
}

#[test]
fn rejects_wrong_types_and_credential_defaults() {
    for index in [1, 2] {
        let mut form: Value = serde_json::from_str(MYSQL_FORM).unwrap();
        form["fields"][index]["default"] = json!("forbidden");
        assert!(describe(MYSQL, &form.to_string()).is_err());
    }
}
