//! One send per idempotency key, however many requests carry it at once.
//!
//! The key is reserved in a single write before anything is sent; whoever loses waits for that
//! send's answer. A send that certainly did not leave frees the key. One whose outcome is unknown
//! (an engine error after dispatch, or a process that died mid-send) is not repeated while its
//! record is fresh: callers are told the outcome is unknown, and only a request made after
//! [`RESERVATION_TTL`] may send again. A send still running in this process is never taken over.
//!
//! A conflict (another payload under the key) is answered only once the key's message went:
//! callers read it as "already sent". Until then another payload gets the unknown outcome.

use std::future::Future;
use std::time::Duration;

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use tokio::time::{Instant, sleep};

use crate::core::sessions::SessionError;
use crate::engines::whatsapp::{EngineError, MediaKind};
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

/// What a media request is compared by: everything the recipient gets, the file's content included.
#[allow(clippy::too_many_arguments)]
pub fn media_hash(
    to: &str,
    kind: MediaKind,
    mime_type: Option<&str>,
    filename: Option<&str>,
    caption: Option<&str>,
    media_url: Option<&str>,
    data_base64: Option<&str>,
    as_voice_note: bool,
    reply_to_message_id: Option<&str>,
) -> String {
    let data = data_base64.map(|b| hex::encode(Sha256::digest(b.trim().as_bytes())));
    let payload = serde_json::json!([
        "media",
        to,
        kind.as_str(),
        mime_type.unwrap_or_default(),
        filename.unwrap_or_default(),
        caption.unwrap_or_default(),
        media_url.unwrap_or_default(),
        data,
        as_voice_note,
        reply_to_message_id.unwrap_or_default(),
    ]);
    hex::encode(Sha256::digest(payload.to_string().as_bytes()))
}

/// Runs `send` for the request that wins `key`; every other request with the same payload gets
/// the same answer. `earlier_hash` is how a previous version recorded this payload: such a
/// record still counts, so nothing it covers is sent again. `send` runs in its own task, so a caller that disconnects cannot cancel it
/// between dispatch and record.
pub async fn once<F>(
    db: &Database,
    key: &str,
    session_id: &str,
    request_hash: &str,
    earlier_hash: Option<&str>,
    send: F,
) -> Result<MessageRecord, SessionError>
where
    F: Future<Output = Result<MessageRecord, SessionError>> + Send + 'static,
{
    let same = |stored: &str| stored == request_hash || Some(stored) == earlier_hash;
    let deadline = Instant::now() + WAIT;
    let (token, live) = loop {
        let record = db.get_idempotency_key(key, session_id).await?;
        if let Some(sent) = record.as_ref().filter(|r| r.response_status == SENT) {
            if !same(&sent.request_hash) {
                return Err(SessionError::Conflict(
                    "idempotency_key already used with a different request payload".into(),
                ));
            }
            return serde_json::from_str(&sent.response_body).map_err(|_| unknown());
        }
        // A send running here decides by its own payload: its record may be about to change.
        if let Some(running) = db.live_send_hash(key, session_id) {
            if running != request_hash || Instant::now() >= deadline {
                return Err(in_progress());
            }
            sleep(POLL).await;
            continue;
        }
        if let Some(record) = record.filter(|r| !older_than(r, RESERVATION_TTL)) {
            match record.response_status {
                // Running in another process, or left by one that stopped.
                IN_FLIGHT
                    if same(&record.request_hash)
                        && !older_than(&record, WAIT)
                        && Instant::now() < deadline =>
                {
                    sleep(POLL).await;
                    continue;
                }
                IN_FLIGHT => return Err(in_progress()),
                // UNKNOWN, or a status this version does not write.
                _ => return Err(unknown()),
            }
        }
        // Claimed before reserving, so only one request here can take a record over.
        let Some(live) = db.claim_live_send(key, session_id, request_hash) else {
            continue;
        };
        let expired_before = Utc::now() - RESERVATION_TTL;
        if let Some(token) = db
            .reserve_idempotency_key(key, session_id, request_hash, expired_before)
            .await?
        {
            break (token, live);
        }
    };

    let (db, key, session_id) = (db.clone(), key.to_string(), session_id.to_string());
    tokio::spawn(async move {
        let result = send.await;
        let recorded = match &result {
            Ok(message) => match serde_json::to_string(message) {
                Ok(body) => {
                    db.complete_idempotency_key(&key, &session_id, &token, &body)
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
        // Held until the outcome is recorded.
        drop(live);
        result
    })
    .await
    .unwrap_or_else(|_| Err(unknown()))
}
