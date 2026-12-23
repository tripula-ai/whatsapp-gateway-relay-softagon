use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::{Arc, Mutex, PoisonError};

use chrono::{DateTime, SecondsFormat, Utc};
use sqlx::FromRow;

use super::{Database, DbError};

#[derive(Debug, Clone, FromRow)]
pub struct IdempotencyRecord {
    pub key: String,
    pub session_id: String,
    pub request_hash: String,
    pub response_status: i64,
    pub response_body: String,
    pub created_at: String,
}

/// The keys, per session, whose send is running in this process, each with its request hash.
pub type LiveSends = Arc<Mutex<HashMap<(String, String), String>>>;

/// Holds a key's place in [`LiveSends`] until dropped, also by a panic or a cancelled task.
pub struct LiveSend {
    sends: LiveSends,
    id: (String, String),
}

impl Drop for LiveSend {
    fn drop(&mut self) {
        self.sends
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.id);
    }
}

impl Database {
    /// Claims `key` for a send of this process; `None` while another one holds it.
    pub fn claim_live_send(
        &self,
        key: &str,
        session_id: &str,
        request_hash: &str,
    ) -> Option<LiveSend> {
        let id = (key.to_string(), session_id.to_string());
        let mut sends = self
            .live_sends
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match sends.entry(id.clone()) {
            Entry::Occupied(_) => None,
            Entry::Vacant(free) => {
                free.insert(request_hash.to_string());
                Some(LiveSend {
                    sends: self.live_sends.clone(),
                    id,
                })
            }
        }
    }

    /// The request hash of the send of `key` running in this process, if any.
    pub fn live_send_hash(&self, key: &str, session_id: &str) -> Option<String> {
        self.live_sends
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(key.to_string(), session_id.to_string()))
            .cloned()
    }

    pub async fn get_idempotency_key(
        &self,
        key: &str,
        session_id: &str,
    ) -> Result<Option<IdempotencyRecord>, DbError> {
        let row = sqlx::query_as::<_, IdempotencyRecord>(
            r#"
            SELECT key, session_id, request_hash, response_status, response_body, created_at
            FROM idempotency_keys
            WHERE key = ?1 AND session_id = ?2
            "#,
        )
        .bind(key)
        .bind(session_id)
        .fetch_optional(self.pool())
        .await?;
        Ok(row)
    }
}

/// `response_status` of a key whose send finished: the row holds the answer to replay. Until
/// then `response_body` holds the token of the reservation.
pub const SENT: i64 = 201;
/// The send ended without telling whether the message left. Never sent again while the record lasts.
pub const UNKNOWN: i64 = 503;
/// Reserved: a send is running (or its process died while it was).
pub const IN_FLIGHT: i64 = 504;

fn stamp(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Micros, true)
}

impl Database {
    /// Reserves `key` for one send, in a single write that only one caller can win. A key with no
    /// record is free; one left unfinished since before `expired_before` can be taken over, with
    /// any payload. The caller holds the key's [`LiveSend`], so a running send of this process is
    /// never taken over. Returns the token that identifies the reservation.
    pub async fn reserve_idempotency_key(
        &self,
        key: &str,
        session_id: &str,
        request_hash: &str,
        expired_before: DateTime<Utc>,
    ) -> Result<Option<String>, DbError> {
        let token = uuid::Uuid::now_v7().to_string();
        let done = sqlx::query(
            r#"
            INSERT INTO idempotency_keys (
                key, session_id, request_hash, response_status, response_body, created_at
            )
            VALUES (?1, ?2, ?3, ?4, ?5, ?8)
            ON CONFLICT (key, session_id) DO UPDATE
            SET request_hash = ?3, response_status = ?4, response_body = ?5, created_at = ?8
            WHERE response_status != ?6 AND created_at < ?7
            "#,
        )
        .bind(key)
        .bind(session_id)
        .bind(request_hash)
        .bind(IN_FLIGHT)
        .bind(&token)
        .bind(SENT)
        .bind(stamp(expired_before))
        .bind(stamp(Utc::now()))
        .execute(self.pool())
        .await?;
        Ok((done.rows_affected() == 1).then_some(token))
    }

    /// Records the answer of a send that went, on its own reservation only.
    pub async fn complete_idempotency_key(
        &self,
        key: &str,
        session_id: &str,
        token: &str,
        response_body: &str,
    ) -> Result<(), DbError> {
        sqlx::query(
            "UPDATE idempotency_keys SET response_status = ?4, response_body = ?5 \
             WHERE key = ?1 AND session_id = ?2 AND response_body = ?3 AND response_status = ?6",
        )
        .bind(key)
        .bind(session_id)
        .bind(token)
        .bind(SENT)
        .bind(response_body)
        .bind(IN_FLIGHT)
        .execute(self.pool())
        .await?;
        Ok(())
    }

    /// Frees a reservation whose send certainly did not leave.
    pub async fn release_idempotency_key(
        &self,
        key: &str,
        session_id: &str,
        token: &str,
    ) -> Result<(), DbError> {
        sqlx::query(
            "DELETE FROM idempotency_keys \
             WHERE key = ?1 AND session_id = ?2 AND response_body = ?3 AND response_status = ?4",
        )
        .bind(key)
        .bind(session_id)
        .bind(token)
        .bind(IN_FLIGHT)
        .execute(self.pool())
        .await?;
        Ok(())
    }

    /// Marks a reservation whose send may or may not have left.
    pub async fn mark_idempotency_key_unknown(
        &self,
        key: &str,
        session_id: &str,
        token: &str,
    ) -> Result<(), DbError> {
        sqlx::query(
            "UPDATE idempotency_keys SET response_status = ?4, created_at = ?5 \
             WHERE key = ?1 AND session_id = ?2 AND response_body = ?3 AND response_status = ?6",
        )
        .bind(key)
        .bind(session_id)
        .bind(token)
        .bind(UNKNOWN)
        .bind(stamp(Utc::now()))
        .bind(IN_FLIGHT)
        .execute(self.pool())
        .await?;
        Ok(())
    }
}
