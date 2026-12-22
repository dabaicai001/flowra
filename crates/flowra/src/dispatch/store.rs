use super::scheduler::Job;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use std::path::Path;
use std::time::Duration;

pub struct Store(Connection);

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
        Ok(Self(db))
    }

    pub fn active(&self, limit: usize) -> Result<Vec<Job>, &'static str> {
        let mut statement = self
            .0
            .prepare("SELECT job_id,record FROM jobs WHERE active=1 ORDER BY rowid LIMIT ?")
            .map_err(|_| "invalid job store")?;
        let rows = statement
            .query_map([limit + 1], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .map_err(|_| "cannot read jobs")?;
        let mut jobs = Vec::new();
        for row in rows {
            let (id, record) = row.map_err(|_| "cannot read job")?;
            let job = decode(&id, &record)?;
            if job.phase.is_terminal() || jobs.len() == limit {
                return Err("invalid active job or capacity below stored jobs");
            }
            jobs.push(job);
        }
        Ok(jobs)
    }

    pub fn get(&self, id: &str) -> Result<Option<Job>, &'static str> {
        let record: Option<String> = self
            .0
            .query_row("SELECT record FROM jobs WHERE job_id=?", [id], |r| r.get(0))
            .optional()
            .map_err(|_| "cannot read job")?;
        record.map(|s| decode(id, &s)).transpose()
    }

    pub fn list(&self, limit: usize, offset: usize) -> Result<Vec<Job>, &'static str> {
        let mut statement = self
            .0
            .prepare("SELECT job_id,record FROM jobs ORDER BY rowid LIMIT ?1 OFFSET ?2")
            .map_err(|_| "invalid job store")?;
        let rows = statement
            .query_map(params![limit as i64, offset as i64], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(|_| "cannot read jobs")?;
        let mut jobs = Vec::new();
        for row in rows {
            let (id, record) = row.map_err(|_| "cannot read job")?;
            jobs.push(decode(&id, &record)?);
        }
        Ok(jobs)
    }

    pub fn by_run_id(&self, run_id: &str) -> Result<Option<Job>, &'static str> {
        let record: Option<String> = self
            .0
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

    pub fn transaction(&self) -> Result<rusqlite::Transaction<'_>, &'static str> {
        self.0
            .unchecked_transaction()
            .map_err(|_| "cannot begin scheduling decision")
    }

    pub fn save(&self, job: &Job) -> Result<(), &'static str> {
        let data = serde_json::to_string(job).map_err(|_| "cannot encode job")?;
        self.0
            .execute(
                "INSERT INTO jobs(job_id,active,record) VALUES(?1,?2,?3)
            ON CONFLICT(job_id) DO UPDATE SET active=excluded.active,record=excluded.record",
                params![job.job_id, !job.phase.is_terminal(), data],
            )
            .map_err(|_| "cannot commit job")?;
        Ok(())
    }
}

fn decode(id: &str, record: &str) -> Result<Job, &'static str> {
    let job: Job = serde_json::from_str(record).map_err(|_| "invalid job record")?;
    if job.job_id != id || !job.valid() {
        return Err("invalid job record");
    }
    Ok(job)
}
