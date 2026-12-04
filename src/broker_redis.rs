use redis::AsyncCommands;
use redis::aio::ConnectionManager;

use crate::error::QueueLineError;
use crate::job::{JobRecord, NewJob, QueueStats, build_job_record, now_ms};

const JOBS_HASH: &str = "ql:jobs";
const DLQ_ZSET: &str = "ql:dlq";

#[derive(Clone)]
pub struct RedisBroker {
    conn: ConnectionManager,
    default_queue: String,
}

impl RedisBroker {
    pub async fn connect(url: &str, default_queue: &str) -> Result<Self, QueueLineError> {
        let client = redis::Client::open(url)?;
        let mut conn = client.get_connection_manager().await?;
        let _: String = redis::cmd("PING").query_async(&mut conn).await?;
        Ok(Self {
            conn,
            default_queue: default_queue.to_owned(),
        })
    }

    fn queue_key(q: &str) -> String {
        format!("ql:queue:{q}")
    }

    fn delayed_key(q: &str) -> String {
        format!("ql:delayed:{q}")
    }

    fn running_key(q: &str) -> String {
        format!("ql:running:{q}")
    }

    fn completed_key(q: &str) -> String {
        format!("ql:completed:{q}")
    }

    fn dlq_queue_key(q: &str) -> String {
        format!("ql:dlq:{q}")
    }

    pub async fn enqueue(&self, spec: NewJob) -> Result<String, QueueLineError> {
        let ts = now_ms();
        let rec = build_job_record(spec, ts);
        let id = rec.id.clone();
        let json = serde_json::to_string(&rec)?;
        let mut conn = self.conn.clone();

        let _: () = conn.hset(JOBS_HASH, &id, json).await?;
        if rec.run_at_ms > ts {
            let _: () = conn
                .zadd(Self::delayed_key(&rec.queue), &id, rec.run_at_ms)
                .await?;
        } else {
            let _: () = conn.lpush(Self::queue_key(&rec.queue), &id).await?;
        }
        Ok(id)
    }

    pub async fn enqueue_batch(&self, specs: Vec<NewJob>) -> Result<Vec<String>, QueueLineError> {
        if specs.is_empty() {
            return Ok(Vec::new());
        }
        let ts = now_ms();
        let mut ids = Vec::with_capacity(specs.len());
        let mut pipe = redis::pipe();
        for spec in specs {
            let rec = build_job_record(spec, ts);
            let id = rec.id.clone();
            let json = serde_json::to_string(&rec)?;
            pipe.cmd("HSET").arg(JOBS_HASH).arg(&id).arg(json).ignore();
            if rec.run_at_ms > ts {
                pipe.cmd("ZADD")
                    .arg(Self::delayed_key(&rec.queue))
                    .arg(rec.run_at_ms)
                    .arg(&id)
                    .ignore();
            } else {
                pipe.cmd("LPUSH")
                    .arg(Self::queue_key(&rec.queue))
                    .arg(&id)
                    .ignore();
            }
            ids.push(id);
        }
        let mut conn = self.conn.clone();
        let _: () = pipe.query_async(&mut conn).await?;
        Ok(ids)
    }

    pub async fn get_job(&self, job_id: &str) -> Result<Option<JobRecord>, QueueLineError> {
        let mut conn = self.conn.clone();
        let raw: Option<String> = conn.hget(JOBS_HASH, job_id).await?;
        match raw {
            Some(s) => Ok(Some(serde_json::from_str(&s)?)),
            None => Ok(None),
        }
    }

    pub async fn claim_next(&self, queues: &[String]) -> Result<Option<JobRecord>, QueueLineError> {
        let now = now_ms();
        let mut conn = self.conn.clone();

        // Promote any due delayed jobs before popping ready work.
        for q in queues {
            let dkey = Self::delayed_key(q);
            let due: Vec<String> = conn.zrangebyscore(&dkey, "-inf", now).await?;
            for id in due {
                let removed: usize = conn.zrem(&dkey, &id).await?;
                if removed > 0 {
                    let _: () = conn.lpush(Self::queue_key(q), &id).await?;
                }
            }
        }

        for q in queues {
            let qkey = Self::queue_key(q);
            let popped: Option<String> = conn.rpop(&qkey, None).await?;
            let Some(job_id) = popped else {
                continue;
            };
            let Some(mut job) = self.get_job(&job_id).await? else {
                continue;
            };
            job.status = "running".into();
            job.attempts += 1;
            job.updated_at_ms = now;
            let json = serde_json::to_string(&job)?;
            let _: () = conn.hset(JOBS_HASH, &job.id, json).await?;
            let _: () = conn
                .zadd(Self::running_key(&job.queue), &job.id, now)
                .await?;
            return Ok(Some(job));
        }
        Ok(None)
    }

    pub async fn complete_job(
        &self,
        job_id: &str,
        result_json: &str,
    ) -> Result<(), QueueLineError> {
        let Some(mut job) = self.get_job(job_id).await? else {
            return Ok(());
        };
        let now = now_ms();
        job.status = "completed".into();
        job.result_json = Some(result_json.to_owned());
        job.error = None;
        job.updated_at_ms = now;

        let mut conn = self.conn.clone();
        let _: () = conn
            .hset(JOBS_HASH, &job.id, serde_json::to_string(&job)?)
            .await?;
        let _: () = conn.zrem(Self::running_key(&job.queue), &job.id).await?;
        let _: () = conn
            .zadd(Self::completed_key(&job.queue), &job.id, now)
            .await?;
        Ok(())
    }

    pub async fn fail_or_retry(
        &self,
        job: &JobRecord,
        err_msg: &str,
    ) -> Result<(), QueueLineError> {
        let now = now_ms();
        let mut updated = job.clone();
        updated.error = Some(err_msg.to_owned());
        updated.updated_at_ms = now;

        let mut conn = self.conn.clone();
        let _: () = conn
            .zrem(Self::running_key(&updated.queue), &updated.id)
            .await?;

        if updated.attempts <= updated.max_retries {
            let exp = updated.attempts.saturating_sub(1).min(20) as i32;
            let delay_ms = (updated.retry_backoff * 2.0_f64.powi(exp) * 1000.0).round() as i64;
            updated.status = "pending".into();
            updated.run_at_ms = now + delay_ms;
            let _: () = conn
                .hset(JOBS_HASH, &updated.id, serde_json::to_string(&updated)?)
                .await?;
            let _: () = conn
                .zadd(
                    Self::delayed_key(&updated.queue),
                    &updated.id,
                    updated.run_at_ms,
                )
                .await?;
        } else {
            updated.status = "dead".into();
            let _: () = conn
                .hset(JOBS_HASH, &updated.id, serde_json::to_string(&updated)?)
                .await?;
            let _: () = conn.zadd(DLQ_ZSET, &updated.id, now).await?;
            let _: () = conn
                .zadd(Self::dlq_queue_key(&updated.queue), &updated.id, now)
                .await?;
        }
        Ok(())
    }

    pub async fn stats(&self, queue: Option<&str>) -> Result<QueueStats, QueueLineError> {
        let q = queue.unwrap_or(&self.default_queue);
        let mut conn = self.conn.clone();
        let pending: usize = conn.llen(Self::queue_key(q)).await?;
        let delayed: usize = conn.zcard(Self::delayed_key(q)).await?;
        let running: usize = conn.zcard(Self::running_key(q)).await?;
        let completed: usize = conn.zcard(Self::completed_key(q)).await?;
        let dead: usize = if queue.is_some() {
            conn.zcard(Self::dlq_queue_key(q)).await?
        } else {
            conn.zcard(DLQ_ZSET).await?
        };
        Ok(QueueStats {
            pending,
            delayed,
            running,
            completed,
            dead,
        })
    }

    pub async fn dead_letters(&self, limit: usize) -> Result<Vec<JobRecord>, QueueLineError> {
        let mut conn = self.conn.clone();
        let ids: Vec<String> = conn.zrangebyscore(DLQ_ZSET, "-inf", "+inf").await?;
        let mut out = Vec::new();
        for id in ids.into_iter().rev().take(limit) {
            if let Some(job) = self.get_job(&id).await? {
                out.push(job);
            }
        }
        Ok(out)
    }

    pub async fn requeue_dead_letter(&self, job_id: &str) -> Result<(), QueueLineError> {
        let Some(mut job) = self.get_job(job_id).await? else {
            return Err(QueueLineError::Queue(format!(
                "job '{job_id}' not found in dead-letter queue"
            )));
        };
        if job.status != "dead" {
            return Err(QueueLineError::Queue(format!(
                "job '{job_id}' is not in dead-letter queue"
            )));
        }
        let now = now_ms();
        job.status = "pending".into();
        job.attempts = 0;
        job.error = None;
        job.run_at_ms = now;
        job.updated_at_ms = now;

        let mut conn = self.conn.clone();
        let _: () = conn.zrem(DLQ_ZSET, &job.id).await?;
        let _: () = conn.zrem(Self::dlq_queue_key(&job.queue), &job.id).await?;
        let _: () = conn
            .hset(JOBS_HASH, &job.id, serde_json::to_string(&job)?)
            .await?;
        let _: () = conn.lpush(Self::queue_key(&job.queue), &job.id).await?;
        Ok(())
    }
}
