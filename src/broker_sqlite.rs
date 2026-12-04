use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};

use crate::error::QueueLineError;
use crate::job::{JobRecord, NewJob, QueueStats, build_job_record, now_ms};

#[derive(Clone)]
pub struct SqliteBroker {
    conn: Arc<Mutex<Connection>>,
}

impl SqliteBroker {
    pub fn open(url: &str) -> Result<Self, QueueLineError> {
        let rest = url
            .strip_prefix("sqlite:///")
            .ok_or_else(|| QueueLineError::Broker(format!("invalid sqlite URL: {url}")))?;

        let conn = if rest == ":memory:" {
            Connection::open_in_memory()?
        } else {
            // Normalize Windows drive paths like `/D:/dir/db.sqlite` -> `D:/dir/db.sqlite`.
            let path_str = if rest.starts_with('/') && rest.as_bytes().get(2) == Some(&b':') {
                &rest[1..]
            } else {
                rest
            };
            let path = PathBuf::from(path_str);
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent).map_err(|e| {
                    QueueLineError::Broker(format!(
                        "failed to create sqlite directory {}: {e}",
                        parent.display()
                    ))
                })?;
            }
            Connection::open(path)?
        };

        conn.busy_timeout(Duration::from_secs(10))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "temp_store", "MEMORY")?;

        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                task TEXT NOT NULL,
                queue TEXT NOT NULL,
                args_json TEXT NOT NULL,
                kwargs_json TEXT NOT NULL,
                status TEXT NOT NULL,
                result_json TEXT,
                error TEXT,
                attempts INTEGER NOT NULL,
                max_retries INTEGER NOT NULL,
                retry_backoff REAL NOT NULL,
                timeout_secs REAL,
                run_at_ms INTEGER NOT NULL,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_jobs_claim ON jobs(queue, status, run_at_ms);
            CREATE INDEX IF NOT EXISTS idx_jobs_dead ON jobs(status, updated_at_ms);",
        )?;

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub fn enqueue(&self, spec: NewJob) -> Result<String, QueueLineError> {
        let ts = now_ms();
        let rec = build_job_record(spec, ts);
        let id = rec.id.clone();
        let conn = self.conn.lock().expect("sqlite lock poisoned");
        conn.execute(
            "INSERT INTO jobs (
                id, task, queue, args_json, kwargs_json, status, result_json, error,
                attempts, max_retries, retry_backoff, timeout_secs, run_at_ms, created_at_ms, updated_at_ms
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL, NULL, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            params![
                rec.id,
                rec.task,
                rec.queue,
                rec.args_json,
                rec.kwargs_json,
                rec.status,
                rec.attempts,
                rec.max_retries,
                rec.retry_backoff,
                rec.timeout_secs,
                rec.run_at_ms,
                rec.created_at_ms,
                rec.updated_at_ms,
            ],
        )?;
        Ok(id)
    }

    pub fn enqueue_batch(&self, specs: Vec<NewJob>) -> Result<Vec<String>, QueueLineError> {
        if specs.is_empty() {
            return Ok(Vec::new());
        }
        let ts = now_ms();
        let mut ids = Vec::with_capacity(specs.len());
        let mut conn = self.conn.lock().expect("sqlite lock poisoned");
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO jobs (
                    id, task, queue, args_json, kwargs_json, status, result_json, error,
                    attempts, max_retries, retry_backoff, timeout_secs, run_at_ms, created_at_ms, updated_at_ms
                ) VALUES (?1, ?2, ?3, ?4, ?5, 'pending', NULL, NULL, 0, ?6, ?7, ?8, ?9, ?10, ?11)",
            )?;
            for spec in specs {
                let rec = build_job_record(spec, ts);
                ids.push(rec.id.clone());
                stmt.execute(params![
                    rec.id,
                    rec.task,
                    rec.queue,
                    rec.args_json,
                    rec.kwargs_json,
                    rec.max_retries,
                    rec.retry_backoff,
                    rec.timeout_secs,
                    rec.run_at_ms,
                    rec.created_at_ms,
                    rec.updated_at_ms,
                ])?;
            }
        }
        tx.commit()?;
        Ok(ids)
    }

    pub fn get_job(&self, job_id: &str) -> Result<Option<JobRecord>, QueueLineError> {
        let conn = self.conn.lock().expect("sqlite lock poisoned");
        let rec = conn
            .query_row(
                "SELECT id, task, queue, args_json, kwargs_json, status, result_json, error,
                        attempts, max_retries, retry_backoff, timeout_secs, run_at_ms,
                        created_at_ms, updated_at_ms
                 FROM jobs WHERE id = ?1",
                params![job_id],
                row_to_job,
            )
            .optional()?;
        Ok(rec)
    }

    pub fn claim_next(&self, queues: &[String]) -> Result<Option<JobRecord>, QueueLineError> {
        if queues.is_empty() {
            return Ok(None);
        }
        let now = now_ms();
        let mut conn = self.conn.lock().expect("sqlite lock poisoned");
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;

        let placeholders: Vec<String> = (2..=queues.len() + 1).map(|i| format!("?{i}")).collect();
        let sql = format!(
            "SELECT id, task, queue, args_json, kwargs_json, status, result_json, error,
                    attempts, max_retries, retry_backoff, timeout_secs, run_at_ms,
                    created_at_ms, updated_at_ms
             FROM jobs
             WHERE status = 'pending' AND run_at_ms <= ?1 AND queue IN ({})
             ORDER BY run_at_ms ASC, created_at_ms ASC
             LIMIT 1",
            placeholders.join(", ")
        );

        let mut param_vals: Vec<rusqlite::types::Value> = Vec::with_capacity(queues.len() + 1);
        param_vals.push(rusqlite::types::Value::Integer(now));
        for q in queues {
            param_vals.push(rusqlite::types::Value::Text(q.clone()));
        }

        let claimed = {
            let mut stmt = tx.prepare(&sql)?;
            stmt.query_row(rusqlite::params_from_iter(param_vals), row_to_job)
                .optional()?
        };

        let Some(mut job) = claimed else {
            tx.commit()?;
            return Ok(None);
        };

        job.status = "running".into();
        job.attempts += 1;
        job.updated_at_ms = now;
        tx.execute(
            "UPDATE jobs SET status = 'running', attempts = ?1, updated_at_ms = ?2 WHERE id = ?3",
            params![job.attempts, job.updated_at_ms, job.id],
        )?;
        tx.commit()?;
        Ok(Some(job))
    }

    pub fn complete_job(&self, job_id: &str, result_json: &str) -> Result<(), QueueLineError> {
        let now = now_ms();
        let conn = self.conn.lock().expect("sqlite lock poisoned");
        conn.execute(
            "UPDATE jobs SET status = 'completed', result_json = ?1, error = NULL, updated_at_ms = ?2 WHERE id = ?3",
            params![result_json, now, job_id],
        )?;
        Ok(())
    }

    pub fn fail_or_retry(&self, job: &JobRecord, err_msg: &str) -> Result<(), QueueLineError> {
        let now = now_ms();
        let conn = self.conn.lock().expect("sqlite lock poisoned");
        if job.attempts <= job.max_retries {
            let exp = job.attempts.saturating_sub(1).min(20) as i32;
            let delay_ms = (job.retry_backoff * 2.0_f64.powi(exp) * 1000.0).round() as i64;
            conn.execute(
                "UPDATE jobs SET status = 'pending', error = ?1, run_at_ms = ?2, updated_at_ms = ?3 WHERE id = ?4",
                params![err_msg, now + delay_ms, now, job.id],
            )?;
        } else {
            conn.execute(
                "UPDATE jobs SET status = 'dead', error = ?1, updated_at_ms = ?2 WHERE id = ?3",
                params![err_msg, now, job.id],
            )?;
        }
        Ok(())
    }

    pub fn stats(&self, queue: Option<&str>) -> Result<QueueStats, QueueLineError> {
        let now = now_ms();
        let conn = self.conn.lock().expect("sqlite lock poisoned");
        let (pending, delayed, running, completed, dead) = match queue {
            Some(q) => (
                conn.query_row(
                    "SELECT COUNT(*) FROM jobs WHERE queue = ?1 AND status = 'pending' AND run_at_ms <= ?2",
                    params![q, now],
                    |r| r.get::<_, i64>(0),
                )?,
                conn.query_row(
                    "SELECT COUNT(*) FROM jobs WHERE queue = ?1 AND status = 'pending' AND run_at_ms > ?2",
                    params![q, now],
                    |r| r.get::<_, i64>(0),
                )?,
                conn.query_row(
                    "SELECT COUNT(*) FROM jobs WHERE queue = ?1 AND status = 'running'",
                    params![q],
                    |r| r.get::<_, i64>(0),
                )?,
                conn.query_row(
                    "SELECT COUNT(*) FROM jobs WHERE queue = ?1 AND status = 'completed'",
                    params![q],
                    |r| r.get::<_, i64>(0),
                )?,
                conn.query_row(
                    "SELECT COUNT(*) FROM jobs WHERE queue = ?1 AND status = 'dead'",
                    params![q],
                    |r| r.get::<_, i64>(0),
                )?,
            ),
            None => (
                conn.query_row(
                    "SELECT COUNT(*) FROM jobs WHERE status = 'pending' AND run_at_ms <= ?1",
                    params![now],
                    |r| r.get::<_, i64>(0),
                )?,
                conn.query_row(
                    "SELECT COUNT(*) FROM jobs WHERE status = 'pending' AND run_at_ms > ?1",
                    params![now],
                    |r| r.get::<_, i64>(0),
                )?,
                conn.query_row(
                    "SELECT COUNT(*) FROM jobs WHERE status = 'running'",
                    [],
                    |r| r.get::<_, i64>(0),
                )?,
                conn.query_row(
                    "SELECT COUNT(*) FROM jobs WHERE status = 'completed'",
                    [],
                    |r| r.get::<_, i64>(0),
                )?,
                conn.query_row(
                    "SELECT COUNT(*) FROM jobs WHERE status = 'dead'",
                    [],
                    |r| r.get::<_, i64>(0),
                )?,
            ),
        };
        Ok(QueueStats {
            pending: pending.max(0) as usize,
            delayed: delayed.max(0) as usize,
            running: running.max(0) as usize,
            completed: completed.max(0) as usize,
            dead: dead.max(0) as usize,
        })
    }

    pub fn dead_letters(&self, limit: usize) -> Result<Vec<JobRecord>, QueueLineError> {
        let conn = self.conn.lock().expect("sqlite lock poisoned");
        let mut stmt = conn.prepare(
            "SELECT id, task, queue, args_json, kwargs_json, status, result_json, error,
                    attempts, max_retries, retry_backoff, timeout_secs, run_at_ms,
                    created_at_ms, updated_at_ms
             FROM jobs WHERE status = 'dead' ORDER BY updated_at_ms DESC LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit as i64], row_to_job)?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item?);
        }
        Ok(out)
    }

    pub fn requeue_dead_letter(&self, job_id: &str) -> Result<(), QueueLineError> {
        let now = now_ms();
        let conn = self.conn.lock().expect("sqlite lock poisoned");
        let updated = conn.execute(
            "UPDATE jobs SET status = 'pending', attempts = 0, error = NULL, run_at_ms = ?1, updated_at_ms = ?1 WHERE id = ?2 AND status = 'dead'",
            params![now, job_id],
        )?;
        if updated == 0 {
            return Err(QueueLineError::Queue(format!(
                "job '{job_id}' not found in dead-letter queue"
            )));
        }
        Ok(())
    }
}

fn row_to_job(row: &Row<'_>) -> rusqlite::Result<JobRecord> {
    Ok(JobRecord {
        id: row.get(0)?,
        task: row.get(1)?,
        queue: row.get(2)?,
        args_json: row.get(3)?,
        kwargs_json: row.get(4)?,
        status: row.get(5)?,
        result_json: row.get(6)?,
        error: row.get(7)?,
        attempts: row.get(8)?,
        max_retries: row.get(9)?,
        retry_backoff: row.get(10)?,
        timeout_secs: row.get(11)?,
        run_at_ms: row.get(12)?,
        created_at_ms: row.get(13)?,
        updated_at_ms: row.get(14)?,
    })
}
