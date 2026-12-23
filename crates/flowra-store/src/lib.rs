//! Production storage adapters for Flowra.
//!
//! The crate separates two durable responsibilities that must be shared
//! across hosts in a production deployment:
//!
//! * [`metadata`] — versioned relational metadata (plans, jobs, sync tasks,
//!   commit decisions, idempotency records and audit) stored in PostgreSQL.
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
pub mod metadata;
pub mod object;
pub mod s3;

pub use cache::{CacheConfig, CachedObjectStore};
pub use error::StoreError;
pub use metadata::{
    AuditEvent, AuditRecord, CommitDecisionInput, CommitDecisionKind, CommitDecisionRecord,
    IdempotencyBegin, JobRecord, METADATA_FORMAT_VERSION, METADATA_LATEST_SCHEMA, NewJob, NewPlan,
    NewSyncTask, ObjectRefInput, ObjectRefRecord, PgConfig, PgMetadataStore, PgSslMode, PlanRecord,
    SyncTaskRecord,
};
pub use object::{
    OBJECT_SCHEMA_VERSION, ObjectInfo, ObjectKind, ObjectStore, PutOutcome, PutStatus,
    canonical_json_sha256_hex, object_key, sha256_hex, validate_digest,
};
pub use s3::{RetryPolicy, S3Config, S3ObjectStore};
