//! Versioned, cross-process runtime document records.
//!
//! Schema v3 adds `flowra_runtime_records` to both production metadata
//! adapters. The table is a namespaced document store for runtime-owned state
//! (scheduling jobs, plugin catalogs, checkpoints) with optimistic concurrency
//! control:
//!
//! * the primary key is the case-sensitive `(scope, key)` pair;
//! * `ordinal` is a database-generated insertion order that survives updates
//!   and is never reused after a delete;
//! * `revision` only increases and is the compare-and-swap token;
//! * `value` is bounded JSON.
//!
//! Mutations are validated before they reach a backend and applied inside a
//! single database transaction. Correctness under concurrency comes from the
//! database primary key, row locks and transactions; this crate holds no
//! process-local record lock.

use async_trait::async_trait;
use serde_json::Value;

use crate::error::StoreError;
use crate::metadata::validate_json;

/// Largest accepted `scope` in UTF-8 bytes.
pub const MAX_RECORD_SCOPE_BYTES: usize = 128;
/// Largest accepted `key` in UTF-8 bytes.
pub const MAX_RECORD_KEY_BYTES: usize = 512;
/// Largest accepted list prefix in UTF-8 bytes.
pub const MAX_RECORD_PREFIX_BYTES: usize = 512;
/// Largest accepted serialized JSON value in bytes.
pub const MAX_RECORD_VALUE_BYTES: usize = 1024 * 1024;
/// Largest accepted list page size.
pub const MAX_RECORD_PAGE: u32 = 1000;

/// A stored runtime document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub scope: String,
    pub key: String,
    pub revision: u64,
    pub sort_key: i64,
    pub value: Value,
}

/// The revision precondition of a write or delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpectedRevision {
    /// Write: insert at revision 1 or update the existing row, incrementing
    /// the revision. Delete: remove the row if it exists.
    Any,
    /// Write: insert only when no row exists, otherwise `Conflict`.
    ///
    /// This expectation is meaningless for a delete and is rejected with
    /// `InvalidInput`.
    Missing,
    /// Write/delete: only apply when the current revision is exactly `n`.
    /// A missing row and a different revision both fail with `Fenced`.
    Revision(u64),
}

/// A conditional upsert of one runtime record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordWrite {
    pub scope: String,
    pub key: String,
    pub expected: ExpectedRevision,
    pub sort_key: i64,
    pub value: Value,
}

/// A conditional delete of one runtime record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteRecord {
    pub scope: String,
    pub key: String,
    pub expected: ExpectedRevision,
}

/// One operation in an atomic runtime-record mutation batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordMutation {
    Write(RecordWrite),
    Delete(DeleteRecord),
}

/// Ordering of a runtime-record listing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordOrder {
    /// Database insertion order, oldest first.
    OrdinalAscending,
    /// `sort_key` descending, ties broken by `key` ascending.
    SortDescending,
}

/// Shared runtime-record contract implemented by every production metadata
/// backend (PostgreSQL and MySQL).
///
/// `write_records` is a convenience wrapper around `mutate_records` that
/// returns the final record for each write. Mutations from one call are
/// applied in input order inside one database transaction: if any entry
/// fails, none of the earlier entries become visible.
#[async_trait]
pub trait RuntimeRecordsStore: Send + Sync {
    /// Read one record. A missing record returns `None`; invalid input and a
    /// corrupt stored document are explicit errors.
    async fn get_record(&self, scope: &str, key: &str) -> Result<Option<Record>, StoreError>;

    /// List records in `scope` whose key starts with `prefix`.
    ///
    /// The empty prefix matches every key in the scope. `limit` must be
    /// 1..=1000; `offset` may be 0. Ordering and pagination are performed by
    /// the database.
    async fn list_records(
        &self,
        scope: &str,
        prefix: &str,
        order: RecordOrder,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<Record>, StoreError>;

    /// Apply an atomic batch of upserts in input order.
    async fn write_records(&self, writes: &[RecordWrite]) -> Result<Vec<Record>, StoreError> {
        let mutations: Vec<RecordMutation> =
            writes.iter().cloned().map(RecordMutation::Write).collect();
        self.mutate_records(&mutations)
            .await?
            .into_iter()
            .map(|record| {
                record.ok_or_else(|| {
                    StoreError::Database(
                        "runtime record write did not return a stored record".to_string(),
                    )
                })
            })
            .collect()
    }

    /// Apply an atomic batch of writes and deletes in input order.
    ///
    /// The returned vector is positionally aligned with `mutations`: a
    /// successful write yields `Some(final_record)` and a delete yields
    /// `None`.
    async fn mutate_records(
        &self,
        mutations: &[RecordMutation],
    ) -> Result<Vec<Option<Record>>, StoreError>;
}

fn validate_bounded_text(
    label: &str,
    value: &str,
    max_bytes: usize,
    allow_empty: bool,
) -> Result<(), StoreError> {
    let too_short = !allow_empty && value.is_empty();
    if too_short || value.len() > max_bytes || value.bytes().any(|byte| byte.is_ascii_control()) {
        let range = if allow_empty {
            format!("0..={max_bytes}")
        } else {
            format!("1..={max_bytes}")
        };
        return Err(StoreError::InvalidInput(format!(
            "{label} must be {range} printable bytes"
        )));
    }
    Ok(())
}

pub(crate) fn validate_record_scope(scope: &str) -> Result<(), StoreError> {
    validate_bounded_text("runtime record scope", scope, MAX_RECORD_SCOPE_BYTES, false)
}

pub(crate) fn validate_record_key(key: &str) -> Result<(), StoreError> {
    validate_bounded_text("runtime record key", key, MAX_RECORD_KEY_BYTES, false)
}

pub(crate) fn validate_record_prefix(prefix: &str) -> Result<(), StoreError> {
    validate_bounded_text(
        "runtime record prefix",
        prefix,
        MAX_RECORD_PREFIX_BYTES,
        true,
    )
}

fn validate_record_value(value: &Value) -> Result<(), StoreError> {
    validate_json("runtime record value", value, MAX_RECORD_VALUE_BYTES)
}

pub(crate) fn validate_record_write(write: &RecordWrite) -> Result<(), StoreError> {
    validate_record_scope(&write.scope)?;
    validate_record_key(&write.key)?;
    validate_record_value(&write.value)
}

pub(crate) fn validate_record_delete(delete: &DeleteRecord) -> Result<(), StoreError> {
    validate_record_scope(&delete.scope)?;
    validate_record_key(&delete.key)?;
    if delete.expected == ExpectedRevision::Missing {
        return Err(StoreError::InvalidInput(
            "runtime record delete requires ExpectedRevision::Any or Revision, not Missing"
                .to_string(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_record_mutations(mutations: &[RecordMutation]) -> Result<(), StoreError> {
    for mutation in mutations {
        match mutation {
            RecordMutation::Write(write) => validate_record_write(write)?,
            RecordMutation::Delete(delete) => validate_record_delete(delete)?,
        }
    }
    Ok(())
}

/// Validate list arguments and return the SQL window `(limit, offset)`.
///
/// `Ok(None)` means the offset exceeds the signed 64-bit range a database
/// `OFFSET` can address; such a page is necessarily empty.
pub(crate) fn record_list_window(
    scope: &str,
    prefix: &str,
    limit: u32,
    offset: u64,
) -> Result<Option<(i64, i64)>, StoreError> {
    validate_record_scope(scope)?;
    validate_record_prefix(prefix)?;
    if limit == 0 || limit > MAX_RECORD_PAGE {
        return Err(StoreError::InvalidInput(format!(
            "runtime record page limit must be 1..={MAX_RECORD_PAGE}"
        )));
    }
    let Ok(offset) = i64::try_from(offset) else {
        return Ok(None);
    };
    Ok(Some((i64::from(limit), offset)))
}

/// Convert a public `u64` revision expectation to the signed BIGINT stored
/// by both databases. `None` cannot match any stored revision.
pub(crate) fn expected_revision_i64(revision: u64) -> Option<i64> {
    i64::try_from(revision).ok()
}

/// ORDER BY expression shared by both adapters.
///
/// `key_column` lets MySQL quote its reserved `key` identifier while keeping
/// one definition of the ordering rules.
pub(crate) fn record_order_clause(order: RecordOrder, key_column: &str) -> String {
    match order {
        RecordOrder::OrdinalAscending => "ordinal ASC".to_string(),
        RecordOrder::SortDescending => format!("sort_key DESC, {key_column} ASC"),
    }
}

/// Prefix predicate used for validating what a backend returned.
pub(crate) fn record_prefix_matches(key: &str, prefix: &str) -> bool {
    key.starts_with(prefix)
}

/// Re-check a record returned by a backend against the request that produced
/// it. A row that cannot belong to the request is reported as `Corrupt`
/// instead of being silently returned to the caller.
pub(crate) fn validate_stored_record(
    record: &Record,
    expected_scope: &str,
    expected_key: Option<&str>,
    expected_prefix: Option<&str>,
) -> Result<(), StoreError> {
    if record.scope != expected_scope {
        return Err(StoreError::Corrupt(format!(
            "runtime record scope mismatch: requested {expected_scope:?}, got {:?}",
            record.scope
        )));
    }
    if let Some(key) = expected_key
        && record.key != key
    {
        return Err(StoreError::Corrupt(format!(
            "runtime record key mismatch: requested {key:?}, got {:?}",
            record.key
        )));
    }
    if let Some(prefix) = expected_prefix
        && !record_prefix_matches(&record.key, prefix)
    {
        return Err(StoreError::Corrupt(format!(
            "runtime record key {:?} does not match the requested prefix",
            record.key
        )));
    }
    if record.revision == 0 {
        return Err(StoreError::Corrupt(
            "runtime record revision must be at least 1".to_string(),
        ));
    }
    validate_record_scope(&record.scope)
        .map_err(|error| StoreError::Corrupt(format!("stored runtime record scope: {error}")))?;
    validate_record_key(&record.key)
        .map_err(|error| StoreError::Corrupt(format!("stored runtime record key: {error}")))?;
    validate_record_value(&record.value)
        .map_err(|error| StoreError::Corrupt(format!("stored runtime record value: {error}")))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn write(scope: &str, key: &str, expected: ExpectedRevision, sort_key: i64) -> RecordWrite {
        RecordWrite {
            scope: scope.to_string(),
            key: key.to_string(),
            expected,
            sort_key,
            value: json!({"nested": {"value": key}}),
        }
    }

    #[test]
    fn scope_and_key_validation_is_bounded_and_control_free() {
        assert!(validate_record_scope(&"s".repeat(MAX_RECORD_SCOPE_BYTES)).is_ok());
        assert!(matches!(
            validate_record_scope(&"s".repeat(MAX_RECORD_SCOPE_BYTES + 1)),
            Err(StoreError::InvalidInput(_))
        ));
        assert!(matches!(
            validate_record_scope(""),
            Err(StoreError::InvalidInput(_))
        ));
        assert!(matches!(
            validate_record_scope("line\nbreak"),
            Err(StoreError::InvalidInput(_))
        ));
        // Limits are byte limits, not character counts.
        assert!(validate_record_scope(&"é".repeat(64)).is_ok());
        assert!(matches!(
            validate_record_scope(&"é".repeat(65)),
            Err(StoreError::InvalidInput(_))
        ));

        assert!(validate_record_key(&"k".repeat(MAX_RECORD_KEY_BYTES)).is_ok());
        assert!(matches!(
            validate_record_key(&"k".repeat(MAX_RECORD_KEY_BYTES + 1)),
            Err(StoreError::InvalidInput(_))
        ));
        assert!(matches!(
            validate_record_key(""),
            Err(StoreError::InvalidInput(_))
        ));
        assert!(matches!(
            validate_record_key("tab\tseparated"),
            Err(StoreError::InvalidInput(_))
        ));
    }

    #[test]
    fn prefix_and_value_bounds_are_validated() {
        assert!(validate_record_prefix("").is_ok());
        assert!(validate_record_prefix(&"p".repeat(MAX_RECORD_PREFIX_BYTES)).is_ok());
        assert!(matches!(
            validate_record_prefix(&"p".repeat(MAX_RECORD_PREFIX_BYTES + 1)),
            Err(StoreError::InvalidInput(_))
        ));
        assert!(matches!(
            validate_record_prefix("nul\0prefix"),
            Err(StoreError::InvalidInput(_))
        ));

        let ok = write("scope", "key", ExpectedRevision::Any, 1);
        assert!(validate_record_write(&ok).is_ok());
        let mut oversized = ok.clone();
        oversized.value = json!({"blob": "x".repeat(MAX_RECORD_VALUE_BYTES)});
        assert!(matches!(
            validate_record_write(&oversized),
            Err(StoreError::InvalidInput(_))
        ));
        let mut bad_scope = ok.clone();
        bad_scope.scope = String::new();
        assert!(matches!(
            validate_record_write(&bad_scope),
            Err(StoreError::InvalidInput(_))
        ));
    }

    #[test]
    fn page_limits_and_offsets_are_bounded() {
        assert_eq!(record_list_window("s", "", 1, 0).unwrap(), Some((1, 0)));
        assert_eq!(
            record_list_window("s", "pre", MAX_RECORD_PAGE, 7).unwrap(),
            Some((i64::from(MAX_RECORD_PAGE), 7))
        );
        assert!(matches!(
            record_list_window("s", "", 0, 0),
            Err(StoreError::InvalidInput(_))
        ));
        assert!(matches!(
            record_list_window("s", "", MAX_RECORD_PAGE + 1, 0),
            Err(StoreError::InvalidInput(_))
        ));
        // An offset no database BIGINT can address produces an empty page, not
        // a wrapped negative OFFSET.
        assert_eq!(record_list_window("s", "", 10, u64::MAX).unwrap(), None);
        assert_eq!(
            record_list_window("s", "", 10, i64::MAX as u64).unwrap(),
            Some((10, i64::MAX))
        );
    }

    #[test]
    fn mutation_validation_rejects_invalid_input_and_missing_delete_expectation() {
        let ok = RecordMutation::Write(write("scope", "key", ExpectedRevision::Any, 0));
        assert!(validate_record_mutations(std::slice::from_ref(&ok)).is_ok());

        let delete_any = RecordMutation::Delete(DeleteRecord {
            scope: "scope".to_string(),
            key: "key".to_string(),
            expected: ExpectedRevision::Any,
        });
        assert!(validate_record_mutations(&[delete_any]).is_ok());

        let delete_revision = RecordMutation::Delete(DeleteRecord {
            scope: "scope".to_string(),
            key: "key".to_string(),
            expected: ExpectedRevision::Revision(3),
        });
        assert!(validate_record_mutations(&[delete_revision]).is_ok());

        let delete_missing = DeleteRecord {
            scope: "scope".to_string(),
            key: "key".to_string(),
            expected: ExpectedRevision::Missing,
        };
        assert!(matches!(
            validate_record_delete(&delete_missing),
            Err(StoreError::InvalidInput(_))
        ));
        let mixed = [ok, RecordMutation::Delete(delete_missing.clone())];
        assert!(matches!(
            validate_record_mutations(&mixed),
            Err(StoreError::InvalidInput(_))
        ));

        let mut bad_delete = delete_missing;
        bad_delete.expected = ExpectedRevision::Any;
        bad_delete.key = String::new();
        assert!(matches!(
            validate_record_delete(&bad_delete),
            Err(StoreError::InvalidInput(_))
        ));
    }

    #[test]
    fn order_clauses_are_explicit_and_backend_aware() {
        assert_eq!(
            record_order_clause(RecordOrder::OrdinalAscending, "key"),
            "ordinal ASC"
        );
        assert_eq!(
            record_order_clause(RecordOrder::SortDescending, "key"),
            "sort_key DESC, key ASC"
        );
        assert_eq!(
            record_order_clause(RecordOrder::SortDescending, "`key`"),
            "sort_key DESC, `key` ASC"
        );
    }

    #[test]
    fn prefix_matching_is_case_sensitive_and_matches_empty_prefix() {
        assert!(record_prefix_matches("tenant:job:1", ""));
        assert!(record_prefix_matches("tenant:job:1", "tenant:job:"));
        assert!(record_prefix_matches("tenant:job:1", "tenant:job:1"));
        assert!(!record_prefix_matches("tenant:job:1", "tenant:Job:"));
        assert!(!record_prefix_matches("tenant:job:1", "tenant:job:2"));
        // LIKE metacharacters in a prefix are literal text, never wildcards.
        assert!(record_prefix_matches("100%_done", "100%_"));
        assert!(!record_prefix_matches("100XXdone", "100%_"));
    }

    #[test]
    fn stored_record_validation_rejects_wrong_scope_key_prefix_and_value() {
        let good = Record {
            scope: "tenant-a".to_string(),
            key: "job:1".to_string(),
            revision: 1,
            sort_key: 0,
            value: json!({"ok": true}),
        };
        assert!(validate_stored_record(&good, "tenant-a", Some("job:1"), None).is_ok());
        assert!(validate_stored_record(&good, "tenant-a", None, Some("job:")).is_ok());
        assert!(matches!(
            validate_stored_record(&good, "tenant-b", None, None),
            Err(StoreError::Corrupt(_))
        ));
        assert!(matches!(
            validate_stored_record(&good, "tenant-a", Some("job:2"), None),
            Err(StoreError::Corrupt(_))
        ));
        assert!(matches!(
            validate_stored_record(&good, "tenant-a", None, Some("Job:")),
            Err(StoreError::Corrupt(_))
        ));

        let mut zero_revision = good.clone();
        zero_revision.revision = 0;
        assert!(matches!(
            validate_stored_record(&zero_revision, "tenant-a", None, None),
            Err(StoreError::Corrupt(_))
        ));

        let mut empty_key = good.clone();
        empty_key.key = String::new();
        assert!(matches!(
            validate_stored_record(&empty_key, "tenant-a", None, None),
            Err(StoreError::Corrupt(_))
        ));

        let mut oversized_value = good;
        oversized_value.value = json!({"blob": "x".repeat(MAX_RECORD_VALUE_BYTES)});
        assert!(matches!(
            validate_stored_record(&oversized_value, "tenant-a", None, None),
            Err(StoreError::Corrupt(_))
        ));
    }

    #[test]
    fn list_contract_model_orders_prefixes_and_pages() {
        // Reference model of the documented list semantics: scope isolation,
        // literal prefix, the two orderings, then offset/limit pagination.
        let rows = [
            ("tenant-a", "job:1", 10_i64, 1_u64),
            ("tenant-a", "job:2", 30, 2),
            ("tenant-a", "job:3", 20, 3),
            ("tenant-a", "job:3:b", 20, 4),
            ("tenant-a", "other", 99, 5),
            ("tenant-b", "job:9", 99, 6),
        ];
        let scoped: Vec<_> = rows
            .iter()
            .filter(|(scope, key, _, _)| *scope == "tenant-a" && record_prefix_matches(key, "job:"))
            .collect();

        let (limit, offset) = record_list_window("tenant-a", "job:", 2, 1)
            .unwrap()
            .unwrap();
        let mut ordinal = scoped.clone();
        ordinal.sort_by_key(|(_, _, _, ordinal)| *ordinal);
        let ordinal_page: Vec<_> = ordinal
            .iter()
            .skip(offset as usize)
            .take(limit as usize)
            .map(|(_, key, _, _)| *key)
            .collect();
        assert_eq!(ordinal_page, vec!["job:2", "job:3"]);

        let mut by_sort = scoped.clone();
        by_sort.sort_by(|left, right| right.2.cmp(&left.2).then_with(|| left.1.cmp(right.1)));
        let sorted_page: Vec<_> = by_sort
            .into_iter()
            .skip(offset as usize)
            .take(limit as usize)
            .map(|(_, key, _, _)| *key)
            .collect();
        assert_eq!(sorted_page, vec!["job:3", "job:3:b"]);

        let (limit, offset) = record_list_window("tenant-a", "", 10, 2).unwrap().unwrap();
        let mut whole_scope: Vec<_> = rows
            .iter()
            .filter(|(scope, _, _, _)| *scope == "tenant-a")
            .collect();
        whole_scope.sort_by_key(|(_, _, _, ordinal)| *ordinal);
        let page: Vec<_> = whole_scope
            .iter()
            .skip(offset as usize)
            .take(limit as usize)
            .map(|(_, k, _, _)| *k)
            .collect();
        assert_eq!(page, vec!["job:3", "job:3:b", "other"]);
        assert!(
            record_list_window("tenant-a", "Job:", 10, 0)
                .unwrap()
                .is_some()
        );
    }
}
