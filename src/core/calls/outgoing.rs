//! Outgoing 1:1 voice calls: the relay rings a phone number on the session's behalf.
//!
//! `place` reserves the session (one call at a time, either direction), asks the engine to send
//! the offer and returns the call id. The engine later reports `answered` (media connected) or
//! an ending; if the callee never picks up the call is given up after the ring timeout with
//! `no_answer`. The audio WebSocket may be opened right after placing: it stays quiet, and agent
//! audio is dropped, until answered.
//!
//! Sending the offer is not bounded by a timeout: once it may have reached WhatsApp, dropping
//! the attempt would leave the callee ringing with nothing tracking the call. A failed placement
//! is therefore never retried here, and clients must not retry it on their own either.

use std::sync::Arc;
use std::time::Instant;

use chrono::Utc;
use serde::Serialize;
use tracing::{info, warn};

use super::{
    CallDirection, CallEntry, CallError, CallManager, CallMedia, CallPhase, INBOUND_BUFFER_FRAMES,
    OUTBOUND_BUFFER_FRAMES, key, run_pacer, same_media,
};
use crate::engines::whatsapp::{CallAudioPorts, CallEndReason, EngineError, IncomingCallInfo};

/// Shortest and longest accepted E.164 number, in digits (country code included).
const MIN_PHONE_DIGITS: usize = 8;
const MAX_PHONE_DIGITS: usize = 15;

/// Result of a successfully placed call, for `POST /v1/sessions/{id}/calls`.
#[derive(Debug, Clone, Serialize)]
pub struct PlacedCall {
    pub call_id: String,
    pub to: String,
    pub direction: CallDirection,
}

/// Check that `to` is an E.164 number written as digits only (no `+`, spaces or punctuation).
pub fn validate_phone(to: &str) -> Result<String, CallError> {
    let to = to.trim();
    let digits_only = !to.is_empty() && to.chars().all(|c| c.is_ascii_digit());
    if !digits_only || !(MIN_PHONE_DIGITS..=MAX_PHONE_DIGITS).contains(&to.len()) {
        return Err(CallError::InvalidNumber(
            "expected the E.164 number as 8 to 15 digits, without '+'".to_string(),
        ));
    }
    Ok(to.to_string())
}

/// The last four digits of a phone number, for logs.
pub fn phone_tail(phone: &str) -> String {
    let digits: Vec<char> = phone.chars().filter(char::is_ascii_digit).collect();
    let tail: String = digits[digits.len().saturating_sub(4)..].iter().collect();
    format!("…{tail}")
}

/// Releases a session's "placing" reservation however `place` returns.
struct PlacingGuard<'a> {
    manager: &'a CallManager,
    session_id: String,
}

impl Drop for PlacingGuard<'_> {
    fn drop(&mut self) {
        self.manager
            .placing
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.session_id);
    }
}

impl CallManager {
    /// Ring `to` (E.164 digits) from the session's number.
    ///
    /// Runs on its own task, so a client that gives up on the HTTP request cannot leave a call
    /// ringing that nobody tracks.
    pub async fn place(
        self: &Arc<Self>,
        session_id: &str,
        to: &str,
    ) -> Result<PlacedCall, CallError> {
        self.ensure_enabled()?;
        let to = validate_phone(to)?;
        let manager = Arc::clone(self);
        let sid = session_id.to_string();
        tokio::spawn(async move { manager.place_inner(&sid, &to).await })
            .await
            .map_err(|e| {
                CallError::Engine(EngineError::Protocol(format!("place task failed: {e}")))
            })?
    }

    fn reserve_session(&self, session_id: &str) -> Result<PlacingGuard<'_>, CallError> {
        let busy = || {
            CallError::Conflict(format!(
                "session {session_id} already has a call; one call at a time"
            ))
        };
        // Lock order: calls table, then placing, then closed_while_placing.
        let table = self.table();
        if table.values().any(|e| e.session_id == session_id) {
            return Err(busy());
        }
        let mut placing = self.placing.lock().unwrap_or_else(|e| e.into_inner());
        if !placing.insert(session_id.to_string()) {
            return Err(busy());
        }
        self.closed_while_placing
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(session_id);
        Ok(PlacingGuard {
            manager: self,
            session_id: session_id.to_string(),
        })
    }

    async fn place_inner(
        self: &Arc<Self>,
        session_id: &str,
        to: &str,
    ) -> Result<PlacedCall, CallError> {
        let _reservation = self.reserve_session(session_id)?;
        let (out_tx, out_rx) = async_channel::bounded(OUTBOUND_BUFFER_FRAMES);
        let (in_tx, in_rx) = async_channel::bounded(INBOUND_BUFFER_FRAMES);
        let media = Arc::new(CallMedia::new_outgoing(in_rx));
        tokio::spawn(run_pacer(Arc::clone(&media), out_tx));
        let ports = CallAudioPorts {
            outbound: out_rx,
            inbound: in_tx,
        };
        let call_id = match self.engine.place_call(session_id, to, ports).await {
            Ok(call_id) => call_id,
            Err(err) => {
                // Stops the pacer; nothing was registered.
                media.ended.send_replace(Some(CallEndReason::Failed));
                warn!(session_id, to = %phone_tail(to), error = err.kind(), "failed to place call");
                return Err(err.into());
            }
        };

        let k = key(session_id, &call_id);
        let now = Utc::now();
        let mut table = self.table();
        let closed = self
            .closed_while_placing
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(session_id);
        if closed {
            drop(table);
            media.ended.send_replace(Some(CallEndReason::SessionClosed));
            warn!(
                session_id,
                call_id, "session closed while placing a call; ending it"
            );
            if let Err(err) = self.engine.end_call(session_id, &call_id).await {
                warn!(
                    session_id,
                    call_id,
                    error = err.kind(),
                    "engine failed to end call"
                );
            }
            return Err(CallError::Engine(EngineError::Protocol(
                "session closed while placing the call".into(),
            )));
        }
        table.insert(
            k.clone(),
            CallEntry {
                session_id: session_id.to_string(),
                info: IncomingCallInfo {
                    call_id: call_id.clone(),
                    from: String::new(),
                    from_phone: None,
                    from_name: None,
                    is_video: false,
                    at: now,
                },
                direction: CallDirection::Outgoing,
                to: Some(to.to_string()),
                phase: CallPhase::Calling,
                accepted_at: None,
                media: Some(Arc::clone(&media)),
            },
        );
        drop(table);
        info!(session_id, call_id, to = %phone_tail(to), "outgoing call ringing");
        self.spawn_ring_timeout(k, media);
        Ok(PlacedCall {
            call_id,
            to: to.to_string(),
            direction: CallDirection::Outgoing,
        })
    }

    fn spawn_ring_timeout(self: &Arc<Self>, k: super::CallKey, media: Arc<CallMedia>) {
        let manager = Arc::clone(self);
        let ring_timeout = self.ring_timeout();
        tokio::spawn(async move {
            tokio::time::sleep(ring_timeout).await;
            let entry = {
                let mut table = manager.table();
                match table.get(&k) {
                    Some(e) if e.phase == CallPhase::Calling && same_media(e, &media) => {
                        table.remove(&k)
                    }
                    _ => None,
                }
            };
            let Some(entry) = entry else { return };
            manager.finish(entry, CallEndReason::NoAnswer).await;
            if let Err(err) = manager.engine.end_call(&k.0, &k.1).await {
                warn!(session_id = %k.0, call_id = %k.1, error = err.kind(), "engine failed to stop ringing");
            }
        });
    }

    /// Whether the session has an outgoing call on, or one being placed.
    pub(super) fn has_outgoing_call(&self, session_id: &str) -> bool {
        let table = self.table();
        if table
            .values()
            .any(|e| e.session_id == session_id && e.direction == CallDirection::Outgoing)
        {
            return true;
        }
        self.placing
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(session_id)
    }

    /// The session is going away: a call still being placed on it is ended when it arrives.
    pub(super) fn mark_closed_if_placing(&self, session_id: &str) {
        let _table = self.table();
        let placing = self.placing.lock().unwrap_or_else(|e| e.into_inner());
        if placing.contains(session_id) {
            self.closed_while_placing
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(session_id.to_string());
        }
    }

    /// The engine reports that the callee of an outgoing call picked up.
    pub async fn on_engine_answered(self: &Arc<Self>, session_id: &str, call_id: &str) {
        let k = key(session_id, call_id);
        // Held across the state change and the publish: `finish` takes it before publishing
        // `call.ended`, so `call.answered` can never come after it.
        let order = self.publish_order.lock().await;
        let (media, to) = {
            let mut table = self.table();
            let Some(entry) = table.get_mut(&k) else {
                return;
            };
            if entry.phase != CallPhase::Calling {
                return;
            }
            let Some(media) = entry.media.clone() else {
                return;
            };
            entry.phase = CallPhase::Active;
            entry.accepted_at = Some((Instant::now(), Utc::now()));
            media.mark_answered();
            (media, entry.to.clone())
        };
        info!(session_id, call_id, "outgoing call answered");
        let data = serde_json::json!({
            "session_id": session_id,
            "call_id": call_id,
            "to": to,
            "at": Utc::now().to_rfc3339(),
        });
        let published = self.events.publish("call.answered", session_id, data).await;
        drop(order);
        if let Err(err) = published {
            warn!(session_id, error = %err, "failed to publish call.answered");
        }
        // The audio socket must be there soon (20 s for outgoing calls by default).
        self.spawn_ws_watchdog(k, media);
    }
}

#[cfg(test)]
mod tests {
    use super::{phone_tail, validate_phone};

    #[test]
    fn phone_numbers_must_be_e164_digits() {
        assert_eq!(validate_phone("5511988887777").unwrap(), "5511988887777");
        assert_eq!(validate_phone(" 5511988887777 ").unwrap(), "5511988887777");
        for bad in [
            "",
            "+5511988887777",
            "55 11 98888-7777",
            "1234567",
            "1234567890123456",
            "abc",
        ] {
            assert!(validate_phone(bad).is_err(), "{bad:?} accepted");
        }
    }

    #[test]
    fn logs_show_only_the_last_four_digits() {
        assert_eq!(phone_tail("5511988887777"), "…7777");
        assert_eq!(phone_tail("12"), "…12");
    }
}
