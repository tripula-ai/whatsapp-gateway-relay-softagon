//! Incoming 1:1 voice calls on a whatsapp-rust session.
//!
//! Keeps, per session, the offers still ringing (whatsapp-rust needs the original
//! `IncomingCall` to answer or decline) and the handles of answered calls, and turns the
//! library's call events into `EngineEvent::CallIncoming` / `EngineEvent::CallEnded`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use chrono::Utc;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};
use whatsapp_rust::voip::{CallEvent, CallHandle, CallTermination};
use whatsapp_rust::wacore::types::call::{CallAction, IncomingCall};
use whatsapp_rust::wacore::types::events::Event;

use super::{CallAudioPorts, CallEndReason, EngineError, EngineEvent, IncomingCallInfo};

/// A ringing offer nobody acted on is dropped after this long (WhatsApp stops ringing ~60 s).
const RINGING_TTL: Duration = Duration::from_secs(120);
/// After the media task stops, wait this long for the caller's `<terminate>` to classify the
/// ending as a remote hangup before calling it a media error.
const ENDED_GRACE: Duration = Duration::from_millis(500);

const TERMINATE_ACCEPTED_ELSEWHERE: &str = "accepted_elsewhere";
const TERMINATE_REJECTED_ELSEWHERE: &str = "rejected_elsewhere";

enum CallSlot {
    Ringing(Box<IncomingCall>),
    /// `accept()` is running. A hangup that arrives meanwhile is recorded here and reported
    /// to the caller of `accept` instead of as a separate event.
    Answering(Option<CallEndReason>),
    Active(CallHandle),
}

/// The call state of one session.
#[derive(Clone)]
pub(super) struct SessionCalls {
    enabled: bool,
    session_id: String,
    tx: mpsc::Sender<EngineEvent>,
    slots: Arc<Mutex<HashMap<String, CallSlot>>>,
}

impl SessionCalls {
    pub(super) fn new(enabled: bool, session_id: &str, tx: mpsc::Sender<EngineEvent>) -> Self {
        Self {
            enabled,
            session_id: session_id.to_string(),
            tx,
            slots: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn slots(&self) -> MutexGuard<'_, HashMap<String, CallSlot>> {
        self.slots.lock().unwrap_or_else(|e| e.into_inner())
    }

    async fn emit_ended(&self, call_id: &str, reason: CallEndReason) {
        let _ = self
            .tx
            .send(EngineEvent::CallEnded {
                session_id: self.session_id.clone(),
                call_id: call_id.to_string(),
                reason,
            })
            .await;
    }

    /// Handle a call-related library event. Returns `false` for any other event.
    pub(super) async fn handle_event(&self, event: &Event) -> bool {
        match event {
            Event::IncomingCall(call) => {
                if self.enabled {
                    self.on_call_stanza(call).await;
                }
                true
            }
            Event::MissedCall(missed) => {
                if self.enabled {
                    self.end_ringing(&missed.call_id, CallEndReason::Missed)
                        .await;
                }
                true
            }
            Event::CallEndedElsewhere(elsewhere) => {
                if self.enabled {
                    self.end_ringing(&elsewhere.call_id, CallEndReason::EndedElsewhere)
                        .await;
                }
                true
            }
            _ => false,
        }
    }

    async fn on_call_stanza(&self, call: &IncomingCall) {
        match &call.action {
            CallAction::Offer {
                call_id,
                caller_pn,
                is_video,
                group_jid,
                ..
            } => {
                if call.offline || call.group.is_some() || group_jid.is_some() {
                    debug!(session_id = %self.session_id, call_id, "ignoring offline or group call offer");
                    return;
                }
                {
                    let mut slots = self.slots();
                    if slots.contains_key(call_id) {
                        return;
                    }
                    slots.insert(call_id.clone(), CallSlot::Ringing(Box::new(call.clone())));
                }
                self.spawn_ringing_ttl(call_id.clone());
                let from = call.from.to_string();
                let from_phone = caller_pn
                    .as_ref()
                    .and_then(|pn| phone_digits(&pn.to_string()))
                    .or_else(|| phone_digits(&from));
                let info = IncomingCallInfo {
                    call_id: call_id.clone(),
                    from,
                    from_phone,
                    from_name: call.notify.clone().filter(|n| !n.trim().is_empty()),
                    is_video: *is_video,
                    at: call
                        .timestamp
                        .map(|ts| {
                            chrono::DateTime::<Utc>::from_timestamp_millis(ts.as_millis())
                                .unwrap_or_else(Utc::now)
                        })
                        .unwrap_or_else(Utc::now),
                };
                let _ = self
                    .tx
                    .send(EngineEvent::CallIncoming {
                        session_id: self.session_id.clone(),
                        call: info,
                    })
                    .await;
            }
            CallAction::Terminate {
                call_id, reason, ..
            } => {
                let elsewhere = matches!(
                    reason.as_deref(),
                    Some(TERMINATE_ACCEPTED_ELSEWHERE) | Some(TERMINATE_REJECTED_ELSEWHERE)
                );
                let reason = {
                    let mut slots = self.slots();
                    match slots.get_mut(call_id) {
                        None => return,
                        Some(CallSlot::Answering(ended)) => {
                            *ended = Some(if elsewhere {
                                CallEndReason::EndedElsewhere
                            } else {
                                CallEndReason::HangupRemote
                            });
                            return;
                        }
                        Some(CallSlot::Active(_)) => CallEndReason::HangupRemote,
                        Some(CallSlot::Ringing(_)) if elsewhere => CallEndReason::EndedElsewhere,
                        Some(CallSlot::Ringing(_)) => CallEndReason::Missed,
                    }
                };
                self.slots().remove(call_id);
                self.emit_ended(call_id, reason).await;
            }
            _ => {}
        }
    }

    async fn end_ringing(&self, call_id: &str, reason: CallEndReason) {
        let removed = {
            let mut slots = self.slots();
            match slots.get_mut(call_id) {
                Some(CallSlot::Ringing(_)) => slots.remove(call_id).is_some(),
                Some(CallSlot::Answering(ended)) => {
                    ended.get_or_insert(reason);
                    false
                }
                _ => false,
            }
        };
        if removed {
            self.emit_ended(call_id, reason).await;
        }
    }

    fn spawn_ringing_ttl(&self, call_id: String) {
        let calls = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(RINGING_TTL).await;
            let mut slots = calls.slots();
            if matches!(slots.get(&call_id), Some(CallSlot::Ringing(_))) {
                slots.remove(&call_id);
            }
        });
    }

    fn take_ringing(&self, call_id: &str) -> Result<Box<IncomingCall>, EngineError> {
        let mut slots = self.slots();
        match slots.remove(call_id) {
            Some(CallSlot::Ringing(call)) => Ok(call),
            Some(other) => {
                slots.insert(call_id.to_string(), other);
                Err(EngineError::Protocol(format!(
                    "call {call_id} was already answered"
                )))
            }
            None => Err(EngineError::Protocol(format!(
                "call {call_id} is not ringing"
            ))),
        }
    }

    pub(super) async fn accept(
        &self,
        client: &whatsapp_rust::Client,
        call_id: &str,
        audio: CallAudioPorts,
    ) -> Result<(), EngineError> {
        let incoming = self.take_ringing(call_id)?;
        self.slots()
            .insert(call_id.to_string(), CallSlot::Answering(None));
        // Opus rather than MLOW: MLOW's decoder drops the caller's first frames of each
        // talkspurt. The library still follows the codec the caller's offer selects.
        let started = client
            .voip()
            .accept(&incoming)
            .audio_opus(audio.outbound, audio.inbound)
            .start()
            .await;
        let ended_meanwhile = match self.slots().remove(call_id) {
            Some(CallSlot::Answering(ended)) => ended,
            // Removed by `end` while answering: treat as a local hangup.
            _ => Some(CallEndReason::HangupLocal),
        };
        match (started, ended_meanwhile) {
            (Ok(handle), None) => {
                self.slots()
                    .insert(call_id.to_string(), CallSlot::Active(handle.clone()));
                info!(session_id = %self.session_id, call_id, "answered call");
                self.spawn_ended_watch(call_id.to_string(), handle);
                Ok(())
            }
            (Ok(handle), Some(reason)) => {
                let _ = handle.terminate().await;
                Err(EngineError::CallEnded(reason))
            }
            (Err(_), Some(reason)) => Err(EngineError::CallEnded(reason)),
            (Err(e), None) => Err(EngineError::Protocol(format!("failed to answer call: {e}"))),
        }
    }

    fn spawn_ended_watch(&self, call_id: String, handle: CallHandle) {
        let calls = self.clone();
        let media_failed = Arc::new(AtomicBool::new(false));
        if let Some(mut events) = handle.take_events() {
            let failed = Arc::clone(&media_failed);
            tokio::spawn(async move {
                while let Ok(event) = events.recv().await {
                    match event {
                        CallEvent::RelayAllocateFailed(_)
                        | CallEvent::RelayAllocateTimedOut
                        | CallEvent::MediaSetupFailed(_)
                        | CallEvent::RelayReconnectTimedOut => {
                            warn!(?event, "call media failed");
                            failed.store(true, Ordering::Release);
                        }
                        other => debug!(event = ?other, "call event"),
                    }
                }
            });
        }
        tokio::spawn(async move {
            handle.wait_ended().await;
            tokio::time::sleep(ENDED_GRACE).await;
            let removed = {
                let mut slots = calls.slots();
                match slots.get(&call_id) {
                    Some(CallSlot::Active(_)) => slots.remove(&call_id).is_some(),
                    _ => false,
                }
            };
            if removed {
                let reason = if media_failed.load(Ordering::Acquire) {
                    CallEndReason::Error
                } else {
                    CallEndReason::HangupRemote
                };
                calls.emit_ended(&call_id, reason).await;
            }
        });
    }

    pub(super) async fn reject(
        &self,
        client: &whatsapp_rust::Client,
        call_id: &str,
    ) -> Result<(), EngineError> {
        let incoming = self.take_ringing(call_id)?;
        client
            .voip()
            .reject(&incoming)
            .await
            .map_err(|e| EngineError::Protocol(format!("failed to reject call: {e}")))
    }

    /// Hang up. Unknown calls are a no-op; a still-ringing one is declined.
    pub(super) async fn end(
        &self,
        client: Option<&whatsapp_rust::Client>,
        call_id: &str,
    ) -> Result<(), EngineError> {
        let slot = self.slots().remove(call_id);
        match slot {
            None | Some(CallSlot::Answering(_)) => Ok(()),
            Some(CallSlot::Active(handle)) => {
                match handle.terminate().await {
                    CallTermination::PeerNotified | CallTermination::AlreadyEnded => {}
                    other => {
                        warn!(session_id = %self.session_id, call_id, outcome = ?other, "hangup not confirmed by the peer")
                    }
                }
                Ok(())
            }
            Some(CallSlot::Ringing(incoming)) => match client {
                Some(client) => client
                    .voip()
                    .reject(&incoming)
                    .await
                    .map_err(|e| EngineError::Protocol(format!("failed to reject call: {e}"))),
                None => Ok(()),
            },
        }
    }
}

/// Digits of a phone-number JID (`5511999990001@s.whatsapp.net`, device suffix allowed).
fn phone_digits(jid: &str) -> Option<String> {
    let (user, server) = jid.split_once('@')?;
    if !server.eq_ignore_ascii_case("s.whatsapp.net") && !server.eq_ignore_ascii_case("c.us") {
        return None;
    }
    let user = user.split([':', '.']).next().unwrap_or(user);
    let digits: String = user.chars().filter(|c| c.is_ascii_digit()).collect();
    (digits.len() >= 7).then_some(digits)
}

#[cfg(test)]
mod tests {
    use super::phone_digits;

    #[test]
    fn phone_digits_only_for_phone_number_jids() {
        assert_eq!(
            phone_digits("5511999990001@s.whatsapp.net").as_deref(),
            Some("5511999990001")
        );
        assert_eq!(
            phone_digits("5511999990001:12@s.whatsapp.net").as_deref(),
            Some("5511999990001")
        );
        assert_eq!(phone_digits("123456789012345@lid"), None);
        assert_eq!(phone_digits("garbage"), None);
    }
}
