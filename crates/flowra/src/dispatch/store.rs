use super::scheduler::Job;
use crate::storage::SharedBackend;
use flowra_store::{DeleteRecord, ExpectedRevision, RecordMutation, RecordOrder, RecordWrite};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::Value;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

pub(super) const JOB_SCOPE: &str = "dispatch.job";
const ACTIVE_SCOPE: &str = "dispatch.active";
const RUN_SCOPE: &str = "dispatch.run";

pub struct Store {
    backend: Backend,
}

enum Backend {
    Local(Connection),
    Shared(Arc<SharedBackend>),
}

impl Store {
    pub fn open(path: &Path) -> Result<Self, &'static str> {
        let db = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
        )
        .map_err(|_| "cannot open job store")?;
        db.busy_timeout(Duration::ZERO)
            .map_err(|_| "job store timeout setup failed")?;
        db.execute_batch(
            "PRAGMA locking_mode=EXCLUSIVE; PRAGMA synchronous=FULL; BEGIN EXCLUSIVE;",
        )
        .map_err(|_| "job store busy or invalid")?;
        let version: i64 = db
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .map_err(|_| "invalid job store")?;
        let app: i64 = db
            .query_row("PRAGMA application_id", [], |r| r.get(0))
            .map_err(|_| "invalid job store")?;
        match (version, app) {
            (0, 0) => {
                let count: i64 = db
                    .query_row("SELECT count(*) FROM sqlite_schema", [], |r| r.get(0))
                    .map_err(|_| "invalid job store")?;
                if count != 0 {
                    return Err("unexpected job store schema");
                }
                db.execute_batch("CREATE TABLE jobs (job_id TEXT NOT NULL UNIQUE, active INTEGER NOT NULL, record TEXT NOT NULL);
                    CREATE INDEX active_jobs ON jobs(active);
                    PRAGMA application_id=1179406167; PRAGMA user_version=1;")
                    .map_err(|_| "cannot initialize job store")?;
            }
            (1, 1179406167) => {}
            _ => return Err("unsupported job store version"),
        }
        db.execute_batch("COMMIT")
            .map_err(|_| "cannot lock job store")?;
        Ok(Self {
            backend: Backend::Local(db),
        })
    }

    pub fn open_shared(shared: Arc<SharedBackend>) -> Result<Self, &'static str> {
        Ok(Self {
            backend: Backend::Shared(shared),
        })
    }

    pub fn active(&self, limit: usize) -> Result<Vec<Job>, &'static str> {
        match &self.backend {
            Backend::Local(db) => {
                let mut statement = db
                    .prepare("SELECT job_id,record FROM jobs WHERE active=1 ORDER BY rowid LIMIT ?")
                    .map_err(|_| "invalid job store")?;
                let rows = statement
                    .query_map([limit + 1], |r| {
                        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                    })
                    .map_err(|_| "cannot read jobs")?;
                let mut jobs = Vec::new();
                for row in rows {
                    let (id, record) = row.map_err(|_| "cannot read jobs")?;
                    let job = decode(&id, &record)?;
                    if job.phase.is_terminal() || jobs.len() == limit {
                        return Err("invalid active job or capacity below stored jobs");
                    }
                    jobs.push(job);
                }
                Ok(jobs)
            }
            Backend::Shared(shared) => {
                let mut jobs = Vec::new();
                loop {
                    // One extra row detects a capacity reduction even when
                    // the saved queue fills an exact number of store pages.
                    let page = (limit - jobs.len() + 1).min(flowra_store::MAX_RECORD_PAGE as usize);
                    let records = shared
                        .list_records(
                            ACTIVE_SCOPE,
                            "",
                            RecordOrder::OrdinalAscending,
                            page as u32,
                            jobs.len() as u64,
                        )
                        .map_err(|_| "cannot read active jobs")?;
                    let count = records.len();
                    for record in records {
                        let job = decode_value(&record.key, record.value)?;
                        if job.phase.is_terminal() || jobs.len() == limit {
                            return Err("invalid active job or capacity below stored jobs");
                        }
                        jobs.push(job);
                    }
                    if count < page {
                        break;
                    }
                }
                Ok(jobs)
            }
        }
    }

    pub fn get(&self, id: &str) -> Result<Option<Job>, &'static str> {
        match &self.backend {
            Backend::Local(db) => {
                let record: Option<String> = db
                    .query_row("SELECT record FROM jobs WHERE job_id=?", [id], |r| r.get(0))
                    .optional()
                    .map_err(|_| "cannot read job")?;
                record.map(|s| decode(id, &s)).transpose()
            }
            Backend::Shared(shared) => shared
                .get_record(JOB_SCOPE, id)
                .map_err(|_| "cannot read job")?
                .map(|record| decode_value(id, record.value))
                .transpose(),
        }
    }

    pub fn list(&self, limit: usize, offset: usize) -> Result<Vec<Job>, &'static str> {
        match &self.backend {
            Backend::Local(db) => {
                let mut statement = db
                    .prepare("SELECT job_id,record FROM jobs ORDER BY rowid LIMIT ?1 OFFSET ?2")
                    .map_err(|_| "invalid job store")?;
                let rows = statement
                    .query_map(params![limit as i64, offset as i64], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })
                    .map_err(|_| "cannot read jobs")?;
                let mut jobs = Vec::new();
                for row in rows {
                    let (id, record) = row.map_err(|_| "cannot read jobs")?;
                    jobs.push(decode(&id, &record)?);
                }
                Ok(jobs)
            }
            Backend::Shared(shared) => shared
                .list_records(
                    JOB_SCOPE,
                    "",
                    RecordOrder::OrdinalAscending,
                    limit.min(1000) as u32,
                    offset as u64,
                )
                .map_err(|_| "cannot read jobs")?
                .into_iter()
                .map(|record| decode_value(&record.key, record.value))
                .collect(),
        }
    }

    pub fn by_run_id(&self, run_id: &str) -> Result<Option<Job>, &'static str> {
        match &self.backend {
            Backend::Local(db) => {
                let record: Option<String> = db
                    .query_row(
                        "SELECT record FROM jobs WHERE json_extract(record,'$.run_id')=?1
                         ORDER BY rowid DESC LIMIT 1",
                        [run_id],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(|_| "cannot read job")?;
                let Some(record) = record else {
                    return Ok(None);
                };
                let job: Job = serde_json::from_str(&record).map_err(|_| "invalid job record")?;
                if !job.valid() {
                    return Err("invalid job record");
                }
                Ok(Some(job))
            }
            Backend::Shared(shared) => {
                let Some(index) = shared
                    .get_record(RUN_SCOPE, run_id)
                    .map_err(|_| "cannot read job index")?
                else {
                    return Ok(None);
                };
                let Some(job_id) = index.value.as_str() else {
                    return Err("invalid job index");
                };
                self.get(job_id)
            }
        }
    }

    /// Persist a set of scheduling mutations atomically.
    pub fn save_many(&self, jobs: &[Job]) -> Result<(), &'static str> {
        if jobs.is_empty() {
            return Ok(());
        }
        match &self.backend {
            Backend::Local(db) => {
                let tx = db
                    .unchecked_transaction()
                    .map_err(|_| "cannot begin scheduling decision")?;
                for job in jobs {
                    let data = serde_json::to_string(job).map_err(|_| "cannot encode job")?;
                    tx.execute(
                        "INSERT INTO jobs(job_id,active,record) VALUES(?1,?2,?3)
                         ON CONFLICT(job_id) DO UPDATE SET active=excluded.active,record=excluded.record",
                        params![job.job_id, !job.phase.is_terminal(), data],
                    )
                    .map_err(|_| "cannot commit job")?;
                }
                tx.commit().map_err(|_| "cannot commit scheduling decision")
            }
            Backend::Shared(shared) => {
                let mut mutations = Vec::with_capacity(jobs.len() * 3);
                for job in jobs {
                    let value = serde_json::to_value(job).map_err(|_| "cannot encode job")?;
                    mutations.push(RecordMutation::Write(RecordWrite {
                        scope: JOB_SCOPE.into(),
                        key: job.job_id.clone(),
                        expected: ExpectedRevision::Any,
                        sort_key: 0,
                        value,
                    }));
                    mutations.push(RecordMutation::Write(RecordWrite {
                        scope: RUN_SCOPE.into(),
                        key: job.run_id.clone(),
                        expected: ExpectedRevision::Any,
                        sort_key: 0,
                        value: Value::String(job.job_id.clone()),
                    }));
                    if job.phase.is_terminal() {
                        if let Some(id) = &job.sync_id {
                            mutations.push(RecordMutation::Write(RecordWrite {
                                scope: "dispatch.history".into(),
                                key: format!("{id}:{}", job.job_id),
                                expected: ExpectedRevision::Any,
                                sort_key: crate::runtime::unix_ms() as i64,
                                value: serde_json::json!({"job":job.job_id,"run":job.run_id}),
                            }));
                        }
                        mutations.push(RecordMutation::Delete(DeleteRecord {
                            scope: ACTIVE_SCOPE.into(),
                            key: job.job_id.clone(),
                            expected: ExpectedRevision::Any,
                        }));
                    } else {
                        mutations.push(RecordMutation::Write(RecordWrite {
                            scope: ACTIVE_SCOPE.into(),
                            key: job.job_id.clone(),
                            expected: ExpectedRevision::Any,
                            sort_key: 0,
                            value: serde_json::to_value(job).map_err(|_| "cannot encode job")?,
                        }));
                    }
                }
                shared
                    .mutate_records(&mutations)
                    .map(|_| ())
                    .map_err(|_| "cannot commit scheduling decision")
            }
        }
    }

    pub fn save(&self, job: &Job) -> Result<(), &'static str> {
        self.save_many(std::slice::from_ref(job))
    }
}

fn decode(id: &str, record: &str) -> Result<Job, &'static str> {
    let job: Job = serde_json::from_str(record).map_err(|_| "invalid job record")?;
    if job.job_id != id || !job.valid() {
        return Err("invalid job record");
    }
    Ok(job)
}

pub(super) fn decode_value(id: &str, record: Value) -> Result<Job, &'static str> {
    let job: Job = serde_json::from_value(record).map_err(|_| "invalid job record")?;
    if job.job_id != id || !job.valid() {
        return Err("invalid job record");
    }
    Ok(job)
}
