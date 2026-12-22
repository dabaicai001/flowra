//! Canonical key encoding and deterministic key-group / unit assignment.
//!
//! The encoding is part of the recovery contract: a key's bytes and its key
//! group must not change across processes, platforms or restarts. Only values
//! with one unambiguous representation are accepted; floating point numbers
//! and non-string object keys are rejected instead of being guessed.

use super::EngineError;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

pub const SHARDING_ALGORITHM: &str = "flowra-keygroup";
pub const SHARDING_VERSION: u8 = 1;
pub const KEY_ENCODING_VERSION: u8 = 1;
pub const DEFAULT_KEY_GROUPS: u16 = 128;
pub const MIN_KEY_GROUPS: u16 = 1;
pub const MAX_KEY_GROUPS: u16 = 1024;
pub const MAX_SHARD_UNITS: u8 = crate::dispatch::MAX_UNITS;
pub const MAX_KEY_BYTES: usize = 4096;
const MAX_KEY_DEPTH: usize = 16;
const KEYGROUP_DOMAIN: &[u8] = b"flowra-keygroup@1\n";

/// Versioned key-group layout. `units` parallel units own contiguous ranges of
/// `keyGroups`; key groups are the unit of future state / timer migration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ShardingSpec {
    pub algorithm: String,
    pub version: u8,
    pub key_groups: u16,
    pub units: u8,
}

impl ShardingSpec {
    pub fn default_spec() -> Self {
        Self {
            algorithm: SHARDING_ALGORITHM.to_owned(),
            version: SHARDING_VERSION,
            key_groups: DEFAULT_KEY_GROUPS,
            units: 1,
        }
    }

    /// Validate algorithm, version and bounds. Callers map the structured
    /// error to the JSON Pointer of the offending input field.
    pub fn check(&self) -> Result<(), EngineError> {
        if self.algorithm != SHARDING_ALGORITHM {
            return Err(EngineError::new(
                "unsupported_sharding_algorithm",
                format!(
                    "sharding algorithm '{}' is not supported; expected {SHARDING_ALGORITHM}",
                    self.algorithm
                ),
            ));
        }
        if self.version != SHARDING_VERSION {
            return Err(EngineError::new(
                "unsupported_sharding_version",
                format!(
                    "sharding version {} is not supported; expected {SHARDING_VERSION}",
                    self.version
                ),
            ));
        }
        if !(MIN_KEY_GROUPS..=MAX_KEY_GROUPS).contains(&self.key_groups) {
            return Err(EngineError::new(
                "invalid_sharding",
                format!("keyGroups must be between {MIN_KEY_GROUPS} and {MAX_KEY_GROUPS}"),
            ));
        }
        if self.units == 0 || self.units > MAX_SHARD_UNITS {
            return Err(EngineError::new(
                "invalid_sharding",
                format!("units must be between 1 and {MAX_SHARD_UNITS}"),
            ));
        }
        if u16::from(self.units) > self.key_groups {
            return Err(EngineError::new(
                "invalid_sharding",
                "units must not exceed keyGroups",
            ));
        }
        Ok(())
    }

    /// Contiguous key-group range rule: unit = floor(keyGroup * units / keyGroups).
    /// `key_group` must be smaller than `key_groups`.
    pub fn unit_for_key_group(&self, key_group: u16) -> u8 {
        let product = u32::from(key_group) * u32::from(self.units);
        (product / u32::from(self.key_groups)) as u8
    }

    /// The key groups owned by `unit`, in ascending order.
    pub fn key_groups_of_unit(&self, unit: u8) -> Vec<u16> {
        (0..self.key_groups)
            .filter(|key_group| self.unit_for_key_group(*key_group) == unit)
            .collect()
    }
}

/// Encode a JSON key canonically:
/// - `null` → `n;`, booleans → `b:1;` / `b:0;`
/// - signed 64-bit integers → `i:<decimal>;` (floats and big integers rejected)
/// - strings → `s:<byte-length>:<utf8>;`
/// - arrays → `a:<count>:[...]`
/// - objects → `o:<count>:{<encoded string key><encoded value>...}` with keys
///   sorted by UTF-8 bytes.
pub fn canonical_key(value: &Value) -> Result<Vec<u8>, EngineError> {
    let mut out = Vec::new();
    encode_value(value, &mut out, 0)?;
    if out.len() > MAX_KEY_BYTES {
        return Err(EngineError::new(
            "invalid_key",
            format!("encoded key exceeds {MAX_KEY_BYTES} bytes"),
        ));
    }
    Ok(out)
}

fn encode_value(value: &Value, out: &mut Vec<u8>, depth: usize) -> Result<(), EngineError> {
    if depth > MAX_KEY_DEPTH {
        return Err(EngineError::new(
            "invalid_key",
            format!("key nesting exceeds {MAX_KEY_DEPTH} levels"),
        ));
    }
    match value {
        Value::Null => out.extend_from_slice(b"n;"),
        Value::Bool(true) => out.extend_from_slice(b"b:1;"),
        Value::Bool(false) => out.extend_from_slice(b"b:0;"),
        Value::Number(number) => {
            let Some(integer) = number.as_i64() else {
                return Err(EngineError::new(
                    "invalid_key",
                    "key numbers must be signed 64-bit integers without a fraction or exponent",
                ));
            };
            out.extend_from_slice(format!("i:{integer};").as_bytes());
        }
        Value::String(text) => encode_string(text, out),
        Value::Array(items) => {
            out.extend_from_slice(format!("a:{}:[", items.len()).as_bytes());
            for item in items {
                encode_value(item, out, depth + 1)?;
            }
            out.push(b']');
        }
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by(|left, right| left.0.as_bytes().cmp(right.0.as_bytes()));
            out.extend_from_slice(format!("o:{}:{{", entries.len()).as_bytes());
            for (key, item) in entries {
                encode_string(key, out);
                encode_value(item, out, depth + 1)?;
            }
            out.push(b'}');
        }
    }
    Ok(())
}

fn encode_string(text: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(b"s:");
    out.extend_from_slice(text.len().to_string().as_bytes());
    out.push(b':');
    out.extend_from_slice(text.as_bytes());
    out.push(b';');
}

/// Deterministic key-group hash: first 8 bytes of SHA-256 over
/// `"flowra-keygroup@1\n" || canonical_key`, interpreted big-endian, modulo
/// the configured number of key groups.
pub fn key_group_for(key: &Value, sharding: &ShardingSpec) -> Result<u16, EngineError> {
    sharding.check()?;
    let encoded = canonical_key(key)?;
    Ok(key_group_from_encoded(&encoded, sharding.key_groups))
}

fn key_group_from_encoded(encoded: &[u8], key_groups: u16) -> u16 {
    let mut hasher = Sha256::new();
    hasher.update(KEYGROUP_DOMAIN);
    hasher.update(encoded);
    let digest = hasher.finalize();
    let mut head = [0_u8; 8];
    head.copy_from_slice(&digest[..8]);
    (u64::from_be_bytes(head) % u64::from(key_groups)) as u16
}

/// Key group and parallel unit for one key.
pub fn assign_key(key: &Value, sharding: &ShardingSpec) -> Result<(u16, u8), EngineError> {
    let key_group = key_group_for(key, sharding)?;
    Ok((key_group, sharding.unit_for_key_group(key_group)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn canonical_encoding_is_unambiguous_and_rejects_floats() {
        let encoded = canonical_key(&json!({"b": [1, "x"], "a": true})).unwrap();
        assert_eq!(encoded, b"o:2:{s:1:a;b:1;s:1:b;a:2:[i:1;s:1:x;]}".to_vec());
        // Values that would collide under a naive JSON stringify stay distinct.
        let keys = [
            json!("1"),
            json!(1),
            json!([1, "2"]),
            json!([1, 2]),
            json!({"a": 1, "b": 2}),
            json!({"b": 2, "a": 1}),
        ];
        assert_ne!(
            canonical_key(&keys[0]).unwrap(),
            canonical_key(&keys[1]).unwrap()
        );
        assert_ne!(
            canonical_key(&keys[2]).unwrap(),
            canonical_key(&keys[3]).unwrap()
        );
        assert_eq!(
            canonical_key(&keys[4]).unwrap(),
            canonical_key(&keys[5]).unwrap()
        );
        for bad in [json!(1.5), json!(1.0), json!(u64::MAX), json!({"k": 0.1})] {
            let error = canonical_key(&bad).unwrap_err();
            assert_eq!(error.code, "invalid_key", "{bad}");
        }
        let deep = "x".repeat(MAX_KEY_BYTES);
        assert_eq!(canonical_key(&json!(deep)).unwrap_err().code, "invalid_key");
        let mut nested = json!(0);
        for _ in 0..20 {
            nested = json!([nested]);
        }
        assert_eq!(canonical_key(&nested).unwrap_err().code, "invalid_key");
    }

    #[test]
    fn canonical_encoding_reference_values_are_stable() {
        // Lock the wire format: changing these values changes the recovery
        // contract and requires a new key encoding / sharding version.
        let encoded = canonical_key(&json!(["order-1", 7])).unwrap();
        assert_eq!(encoded, b"a:2:[s:7:order-1;i:7;]".to_vec());
        let mut sharding = ShardingSpec::default_spec();
        sharding.key_groups = 128;
        sharding.units = 2;
        let group = key_group_for(&json!("order-1"), &sharding).unwrap();
        let unit = sharding.unit_for_key_group(group);
        assert!(group < 128 && unit < 2);
        let mut reversed = sharding.clone();
        reversed.key_groups = 256;
        let group_256 = key_group_for(&json!("order-1"), &reversed).unwrap();
        // The first 8 hash bytes do not change with key group count.
        assert_eq!(u32::from(group), u32::from(group_256) % 128);
        assert!((group_256 as u32) >= 128 || u32::from(group_256) == u32::from(group));
    }

    #[test]
    fn sharding_is_repeatable_balanced_and_contiguous() {
        let mut sharding = ShardingSpec::default_spec();
        sharding.key_groups = 128;
        sharding.units = 4;
        sharding.check().unwrap();
        let keys: Vec<Value> = (0..1000).map(|i| json!({"order_id": i})).collect();
        let first: Vec<(u16, u8)> = keys
            .iter()
            .map(|key| assign_key(key, &sharding).unwrap())
            .collect();
        let second: Vec<(u16, u8)> = keys
            .iter()
            .map(|key| assign_key(key, &sharding).unwrap())
            .collect();
        assert_eq!(first, second);
        let mut counts = [0_u32; 4];
        for (_, unit) in &first {
            counts[*unit as usize] += 1;
        }
        // 1000 keys over 4 units: no unit should get less than half the mean.
        for count in counts {
            assert!(count > 125 && count < 375, "unbalanced units: {counts:?}");
        }
        // Units own contiguous key-group ranges; every key group has one owner.
        for unit in 0..sharding.units {
            let groups = sharding.key_groups_of_unit(unit);
            assert!(!groups.is_empty());
            assert!(groups.windows(2).all(|pair| pair[1] == pair[0] + 1));
            assert!(
                groups
                    .iter()
                    .all(|group| sharding.unit_for_key_group(*group) == unit)
            );
        }
        // Changing parallelism keeps the key group and remaps only its owner.
        let mut more = sharding.clone();
        more.units = 8;
        for (key, (group, _)) in keys.iter().zip(&first) {
            let (again, unit) = assign_key(key, &more).unwrap();
            assert_eq!(again, *group);
            assert_eq!(unit, more.unit_for_key_group(*group));
        }
    }

    #[test]
    fn sharding_rejects_bad_configuration() {
        let mut sharding = ShardingSpec::default_spec();
        sharding.algorithm = "murmur".into();
        assert_eq!(
            sharding.check().unwrap_err().code,
            "unsupported_sharding_algorithm"
        );
        let mut sharding = ShardingSpec::default_spec();
        sharding.version = 2;
        assert_eq!(
            sharding.check().unwrap_err().code,
            "unsupported_sharding_version"
        );
        let mut sharding = ShardingSpec::default_spec();
        sharding.key_groups = 0;
        assert_eq!(sharding.check().unwrap_err().code, "invalid_sharding");
        let mut sharding = ShardingSpec::default_spec();
        sharding.key_groups = 2;
        sharding.units = 3;
        assert_eq!(sharding.check().unwrap_err().code, "invalid_sharding");
        let mut sharding = ShardingSpec::default_spec();
        sharding.units = 0;
        assert_eq!(sharding.check().unwrap_err().code, "invalid_sharding");
    }
}
