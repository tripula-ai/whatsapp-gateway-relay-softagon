//! One send per idempotency key, however many requests carry it at once.
//!
//! The key is reserved in a single write before anything is sent; whoever loses waits for that
//! send's answer. A send that certainly did not leave frees the key. One whose outcome is unknown
//! (an engine error after dispatch, or a process that died mid-send) is never repeated while its
//! record is fresh: callers are told the outcome is unknown, and only an identical request made
//! after [`RESERVATION_TTL`] may send again.

use std::future::Future;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::time::{Instant, sleep};

use crate::core::sessions::SessionError;
use crate::engines::whatsapp::EngineError;
use crate::storage::database::Database;
use crate::storage::database::idempotency::{IN_FLIGHT, IdempotencyRecord, SENT};
use crate::storage::database::messages::MessageRecord;

/// How long an unfinished record holds its key.
pub const RESERVATION_TTL: Duration = Duration::from_secs(10 * 60);
/// How long a request waits for the send that holds its key.
const WAIT: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_millis(100);

fn unknown() -> SessionError {
    SessionError::Unsure(
        "the outcome of the send with this idempotency key is unknown; it was not sent again"
            .into(),
    )
}

fn in_progress() -> SessionError {
    SessionError::Unsure(
        "a send with this idempotency key is still in progress; it was not sent again".into(),
    )
}

/// Errors raised before the message could have left.
fn nothing_sent(error: &SessionError) -> bool {
    matches!(
        error,
        SessionError::NotFound(_)
            | SessionError::MessageNotFound(_)
            | SessionError::RateLimited(_)
            | SessionError::BadRequest(_)
            | SessionError::Conflict(_)
            | SessionError::Media(_)
            | SessionError::Engine(
                EngineError::SessionNotFound(_)
                    | EngineError::NotConnected(_)
                    | EngineError::InvalidRecipient(_)
                    | EngineError::NotOnWhatsApp(_)
                    | EngineError::Media(_)
            )
    )
}

fn older_than(record: &IdempotencyRecord, age: Duration) -> bool {
    DateTime::parse_from_rfc3339(&record.created_at)
        .ok()
        .and_then(|at| (Utc::now() - at.with_timezone(&Utc)).to_std().ok())
        .is_some_and(|elapsed| elapsed >= age)
}

/// Runs `send` for the request that wins `key`; every other request with the same payload gets
/// the same answer. `send` runs in its own task, so a caller that disconnects cannot cancel it
/// between dispatch and record.
pub async fn once<F>(
    db: &Database,
    key: &str,
    session_id: &str,
    request_hash: &str,
    send: F,
) -> Result<MessageRecord, SessionError>
where
    F: Future<Output = Result<MessageRecord, SessionError>> + Send + 'static,
{
    let deadline = Instant::now() + WAIT;
    let token = loop {
        if let Some(record) = db.get_idempotency_key(key, session_id).await? {
            if record.request_hash != request_hash {
                return Err(SessionError::Conflict(
                    "idempotency_key already used with a different request payload".into(),
                ));
            }
            if record.response_status == SENT {
                return serde_json::from_str(&record.response_body).map_err(|_| unknown());
            }
            if !older_than(&record, RESERVATION_TTL) {
                match record.response_status {
                    IN_FLIGHT if !older_than(&record, WAIT) && Instant::now() < deadline => {
                        sleep(POLL).await;
                        continue;
                    }
                    IN_FLIGHT => return Err(in_progress()),
                    // UNKNOWN, or a status this version does not write.
                    _ => return Err(unknown()),
                }
            }
        }
        let expired_before = Utc::now() - RESERVATION_TTL;
        if let Some(token) = db
            .reserve_idempotency_key(key, session_id, request_hash, expired_before)
            .await?
        {
            break token;
        }
    };

    let (db, key, session_id, hash) = (
        db.clone(),
        key.to_string(),
        session_id.to_string(),
        request_hash.to_string(),
    );
    tokio::spawn(async move {
        let result = send.await;
        let recorded = match &result {
            Ok(message) => match serde_json::to_string(message) {
                Ok(body) => {
                    db.complete_idempotency_key(&key, &session_id, &hash, &body)
                        .await
                }
                Err(e) => Err(e.into()),
            },
            Err(e) if nothing_sent(e) => {
                db.release_idempotency_key(&key, &session_id, &token).await
            }
            Err(_) => {
                db.mark_idempotency_key_unknown(&key, &session_id, &token)
                    .await
            }
        };
        if let Err(error) = recorded {
            // The reservation stays, so this key is not sent again while it lasts.
            tracing::error!(%error, "could not record the outcome of an idempotent send");
        }
        result
    })
    .await
    .unwrap_or_else(|_| Err(unknown()))
}
