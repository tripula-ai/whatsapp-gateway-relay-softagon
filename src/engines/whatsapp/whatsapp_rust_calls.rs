//! 1:1 voice calls on a whatsapp-rust session, incoming and outgoing.
//!
//! Keeps, per session, the offers still ringing (whatsapp-rust needs the original
//! `IncomingCall` to answer or decline), the handles of answered calls and of calls we placed,
//! and turns the library's call events into `EngineEvent::CallIncoming` /
//! `EngineEvent::CallAnswered` / `EngineEvent::CallEnded`.
//!
//! Outgoing calls, as whatsapp-rust 0.8 signals them:
//! - answered: `CallEvent::MediaConnected` on the handle's event queue (the callee's `<accept>`
//!   was verified, receive keys installed and the relay allocated);
//! - declined: a `<reject>` stanza (`Event::IncomingCall` with `CallAction::Reject`) without a
//!   reason. `busy` / `enc` rejects are per device (a companion without voice also says `busy`)
//!   and the other devices keep ringing, so they are ignored; the library does not expose how
//!   many devices ring, so the relay never reports `busy`;
//! - hung up / gave up: a `<terminate>` stanza (`CallAction::Terminate`);
//! - media failure: `RelayAllocateFailed` / `RelayAllocateTimedOut` / `MediaSetupFailed` /
//!   `RelayReconnectTimedOut`.
//!
//! The library has no ring timeout of its own; the call manager gives up after 45 s.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use chrono::Utc;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};
use whatsapp_rust::Jid;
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
/// `<reject reason="busy">`: that callee device is on another call.
const REJECT_BUSY: &str = "busy";
/// `<reject reason="enc">`: that callee device could not decrypt the offer.
const REJECT_ENC: &str = "enc";

/// A call this session placed.
#[derive(Clone)]
struct OutgoingSlot {
    handle: CallHandle,
    /// Set on `MediaConnected`: the callee picked up.
    answered: Arc<AtomicBool>,
}

enum CallSlot {
    Ringing(Box<IncomingCall>),
    /// `accept()` is running. A hangup that arrives meanwhile is recorded here and reported
    /// to the caller of `accept` instead of as a separate event.
    Answering(Option<CallEndReason>),
    Active(CallHandle),
    Outgoing(OutgoingSlot),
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
                        Some(CallSlot::Outgoing(out)) => {
                            if out.answered.load(Ordering::Acquire) {
                                CallEndReason::HangupRemote
                            } else {
                                CallEndReason::NoAnswer
                            }
                        }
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
            CallAction::Reject {
                call_id, reason, ..
            } => self.on_outgoing_reject(call_id, reason.as_deref()).await,
            _ => {}
        }
    }

    /// The callee (one of its devices) declined a call we placed.
    async fn on_outgoing_reject(&self, call_id: &str, reason: Option<&str>) {
        let ended = {
            let mut slots = self.slots();
            if !matches!(slots.get(call_id), Some(CallSlot::Outgoing(_))) {
                return;
            }
            match reason {
                // Per device: the callee's other devices keep ringing (the library keeps the call).
                Some(REJECT_BUSY) | Some(REJECT_ENC) => false,
                _ => slots.remove(call_id).is_some(),
            }
        };
        if ended {
            info!(session_id = %self.session_id, call_id, "outgoing call declined");
            self.emit_ended(call_id, CallEndReason::Rejected).await;
        }
    }

    /// Place a 1:1 voice call to `peer` and wire its audio. Returns the call id.
    pub(super) async fn place(
        &self,
        client: &whatsapp_rust::Client,
        peer: &Jid,
        audio: CallAudioPorts,
    ) -> Result<String, EngineError> {
        if !self.enabled {
            return Err(EngineError::Protocol("calls are disabled".into()));
        }
        // Opus, as when answering: the library offers this single profile to the callee.
        let handle = client
            .voip()
            .call(peer)
            .audio_opus(audio.outbound, audio.inbound)
            .start()
            .await
            .map_err(|e| {
                // The library's message may carry a JID: log and return only the kind.
                let kind = call_error_kind(&e);
                warn!(session_id = %self.session_id, error = kind, "whatsapp-rust refused the call");
                match e {
                    whatsapp_rust::CallError::NoDevices => {
                        EngineError::NotOnWhatsApp("the number has no WhatsApp devices".into())
                    }
                    _ => EngineError::Protocol(format!("failed to place call ({kind})")),
                }
            })?;
        let call_id = handle.call_id().to_string();
        let slot = OutgoingSlot {
            handle: handle.clone(),
            answered: Arc::new(AtomicBool::new(false)),
        };
        self.slots()
            .insert(call_id.clone(), CallSlot::Outgoing(slot.clone()));
        info!(session_id = %self.session_id, call_id, "placed call");
        self.spawn_outgoing_watch(call_id.clone(), slot);
        Ok(call_id)
    }

    fn spawn_outgoing_watch(&self, call_id: String, slot: OutgoingSlot) {
        let media_failed = Arc::new(AtomicBool::new(false));
        if let Some(mut events) = slot.handle.take_events() {
            let failed = Arc::clone(&media_failed);
            let answered = Arc::clone(&slot.answered);
            let calls = self.clone();
            let id = call_id.clone();
            tokio::spawn(async move {
                while let Ok(event) = events.recv().await {
                    match event {
                        CallEvent::MediaConnected => {
                            if !answered.swap(true, Ordering::AcqRel) {
                                info!(session_id = %calls.session_id, call_id = %id, "outgoing call answered");
                                let _ = calls
                                    .tx
                                    .send(EngineEvent::CallAnswered {
                                        session_id: calls.session_id.clone(),
                                        call_id: id.clone(),
                                    })
                                    .await;
                            }
                        }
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
        let calls = self.clone();
        tokio::spawn(async move {
            slot.handle.wait_ended().await;
            tokio::time::sleep(ENDED_GRACE).await;
            let removed = {
                let mut slots = calls.slots();
                match slots.get(&call_id) {
                    Some(CallSlot::Outgoing(_)) => slots.remove(&call_id).is_some(),
                    _ => false,
                }
            };
            if removed {
                let answered = slot.answered.load(Ordering::Acquire);
                let failed = media_failed.load(Ordering::Acquire);
                let reason = outgoing_end_reason(answered, failed);
                calls.emit_ended(&call_id, reason).await;
            }
        });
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
            Some(CallSlot::Active(handle))
            | Some(CallSlot::Outgoing(OutgoingSlot { handle, .. })) => {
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

/// Why a placed call ended when no stanza said so: the library tore it down on its own.
/// Before an answer we cannot tell why, so it is `failed`; after, the callee went away (or the
/// media did).
fn outgoing_end_reason(answered: bool, media_failed: bool) -> CallEndReason {
    match (answered, media_failed) {
        (true, true) => CallEndReason::Error,
        (true, false) => CallEndReason::HangupRemote,
        (false, _) => CallEndReason::Failed,
    }
}

/// A short name for a whatsapp-rust call error, for logs and API errors.
fn call_error_kind(error: &whatsapp_rust::CallError) -> &'static str {
    use whatsapp_rust::CallError as E;
    match error {
        E::Send(_) => "send",
        E::NoDevices => "no_devices",
        E::Setup(_) => "setup",
        E::Connect(_) => "connect",
        E::Media(_) => "media",
        E::MissingAudio => "missing_audio",
        _ => "other",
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
    use super::{CallEndReason, outgoing_end_reason, phone_digits};

    #[test]
    fn outgoing_calls_ended_by_the_library_get_a_reason() {
        assert_eq!(outgoing_end_reason(false, false), CallEndReason::Failed);
        assert_eq!(outgoing_end_reason(false, true), CallEndReason::Failed);
        assert_eq!(
            outgoing_end_reason(true, false),
            CallEndReason::HangupRemote
        );
        assert_eq!(outgoing_end_reason(true, true), CallEndReason::Error);
    }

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
