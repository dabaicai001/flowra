//! Production storage adapters for Flowra.
//!
//! The crate separates two durable responsibilities that must be shared
//! across hosts in a production deployment:
//!
//! * [`metadata`] — the versioned relational metadata contract stored in
//!   PostgreSQL or MySQL ([`mysql`]).
//! * [`records`] — the schema v3 cross-process runtime document record
//!   contract shared by both metadata adapters.
//! * [`object`] — immutable, content-addressed objects (`plugin-package`,
//!   `snapshot`, `log-shard`, `checkpoint`) stored through an
//!   S3-compatible endpoint ([`s3`]).
//!
//! Both adapters are explicit about versions and integrity. `cache` is only
//! a bounded, rebuildable local cache in front of an authoritative object
//! store; it is never a source of truth.
//!
//! P02a scope: adapters, version/checksum/commit interfaces and live
//! verification against real external services. Rewiring the Coordinator,
//! Worker and legacy local stores (P02b) requires P03 and is intentionally
//! not performed here.

pub mod cache;
pub mod error;
pub mod hdfs;
pub mod lifecycle;
pub mod metadata;
pub mod mysql;
pub mod object;
pub mod records;
pub mod s3;
pub mod transfer;

pub use cache::{CacheConfig, CachedObjectStore};
pub use error::StoreError;
pub use hdfs::{HdfsConfig, HdfsCredentials, HdfsObjectStore, KerberosSpnego};
pub use metadata::{
    AuditEvent, AuditRecord, CommitDecisionInput, CommitDecisionKind, CommitDecisionRecord,
    IdempotencyBegin, JobRecord, METADATA_FORMAT_VERSION, METADATA_LATEST_SCHEMA, MetadataStore,
    NewJob, NewPlan, NewSyncTask, ObjectRefInput, ObjectRefRecord, PgConfig, PgMetadataStore,
    PgSslMode, PlanRecord, SyncTaskRecord,
};
pub use mysql::{MySqlConfig, MySqlMetadataStore, MySqlSslMode};
pub use object::{
    OBJECT_SCHEMA_VERSION, ObjectInfo, ObjectKind, ObjectStore, PutOutcome, PutStatus,
    canonical_json_sha256_hex, object_key, sha256_hex, validate_digest,
};
pub use records::{
    DeleteRecord, ExpectedRevision, MAX_RECORD_KEY_BYTES, MAX_RECORD_PAGE, MAX_RECORD_PREFIX_BYTES,
    MAX_RECORD_SCOPE_BYTES, MAX_RECORD_VALUE_BYTES, Record, RecordMutation, RecordOrder,
    RecordWrite, RuntimeRecordsStore,
};
pub use s3::{RetryPolicy, S3Config, S3ObjectStore};
