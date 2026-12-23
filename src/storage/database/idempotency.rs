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

impl Database {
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

/// `response_status` of a key whose send finished: the row holds the answer to replay.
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
    /// record is free; one left unfinished since before `expired_before` can be taken over by a
    /// request with the same payload. Returns the token that identifies the reservation.
    pub async fn reserve_idempotency_key(
        &self,
        key: &str,
        session_id: &str,
        request_hash: &str,
        expired_before: DateTime<Utc>,
    ) -> Result<Option<String>, DbError> {
        let token = stamp(Utc::now());
        let done = sqlx::query(
            r#"
            INSERT INTO idempotency_keys (
                key, session_id, request_hash, response_status, response_body, created_at
            )
            VALUES (?1, ?2, ?3, ?4, '', ?5)
            ON CONFLICT (key, session_id) DO UPDATE
            SET response_status = ?4, response_body = '', created_at = ?5
            WHERE response_status != ?6 AND request_hash = ?3 AND created_at < ?7
            "#,
        )
        .bind(key)
        .bind(session_id)
        .bind(request_hash)
        .bind(IN_FLIGHT)
        .bind(&token)
        .bind(SENT)
        .bind(stamp(expired_before))
        .execute(self.pool())
        .await?;
        Ok((done.rows_affected() == 1).then_some(token))
    }

    /// Records the answer of a send that went.
    pub async fn complete_idempotency_key(
        &self,
        key: &str,
        session_id: &str,
        request_hash: &str,
        response_body: &str,
    ) -> Result<(), DbError> {
        sqlx::query(
            "UPDATE idempotency_keys SET response_status = ?4, response_body = ?5 \
             WHERE key = ?1 AND session_id = ?2 AND request_hash = ?3",
        )
        .bind(key)
        .bind(session_id)
        .bind(request_hash)
        .bind(SENT)
        .bind(response_body)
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
             WHERE key = ?1 AND session_id = ?2 AND created_at = ?3 AND response_status = ?4",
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
             WHERE key = ?1 AND session_id = ?2 AND created_at = ?3 AND response_status = ?6",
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
