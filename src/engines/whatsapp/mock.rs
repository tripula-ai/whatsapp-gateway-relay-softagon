use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{Duration, Utc};
use tokio::sync::{RwLock, mpsc};

use super::{
    CallAudioPorts, CallEndReason, EngineError, EngineEvent, InboundMessage, IncomingCallInfo,
    PairCodePayload, QrPayload, SendMediaParams, SendResult, SendTextParams,
    SessionConnectionState, WhatsAppEngine, format_pair_code,
};

struct MockSessionState {
    status: SessionConnectionState,
    qr: Option<QrPayload>,
    pair_code: Option<PairCodePayload>,
    event_tx: mpsc::Sender<EngineEvent>,
}

/// State of a fake call in the mock engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MockCallState {
    Ringing,
    /// An outgoing call ringing the callee.
    Calling,
    Active,
    Rejected,
    Ended,
}

/// The engine side of a fake call's audio: what the relay sends to the "caller", and a way to
/// play "caller" audio into the relay.
#[derive(Clone)]
pub struct MockCallAudio {
    pub to_caller: async_channel::Receiver<Vec<i16>>,
    pub from_caller: async_channel::Sender<Vec<i16>>,
}

struct MockCall {
    state: MockCallState,
    audio: Option<MockCallAudio>,
}

type MockCallMap = Arc<RwLock<HashMap<(String, String), MockCall>>>;

#[derive(Clone, Default)]
pub struct MockWhatsAppEngine {
    sessions: Arc<RwLock<HashMap<String, MockSessionState>>>,
    calls: MockCallMap,
    accept_delay: Arc<std::sync::Mutex<std::time::Duration>>,
    hangup_during_accept: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    not_on_whatsapp: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    next_outgoing: Arc<std::sync::atomic::AtomicU64>,
    place_delay: Arc<std::sync::Mutex<std::time::Duration>>,
    send_delay: Arc<std::sync::Mutex<std::time::Duration>>,
    send_failure: Arc<std::sync::Mutex<Option<EngineError>>>,
    /// Outgoing calls placed: (session id, number, call id).
    pub placed_calls: Arc<RwLock<Vec<(String, String, String)>>>,
    pub sent_texts: Arc<RwLock<Vec<(String, SendTextParams)>>>,
    pub sent_media: Arc<RwLock<Vec<(String, SendMediaParams)>>>,
}

impl MockWhatsAppEngine {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn simulate_connected(&self, session_id: &str, phone: &str, jid: &str) {
        let tx = {
            let mut guard = self.sessions.write().await;
            if let Some(s) = guard.get_mut(session_id) {
                s.status = SessionConnectionState::Connected;
                s.qr = None;
                s.pair_code = None;
                Some(s.event_tx.clone())
            } else {
                None
            }
        };
        if let Some(tx) = tx {
            let _ = tx
                .send(EngineEvent::StatusChanged {
                    session_id: session_id.to_string(),
                    status: SessionConnectionState::Connected,
                    phone_number: Some(phone.to_string()),
                    jid: Some(jid.to_string()),
                    reason: None,
                })
                .await;
        }
    }

    pub async fn simulate_inbound_message(&self, session_id: &str, message: InboundMessage) {
        let tx = {
            let guard = self.sessions.read().await;
            guard.get(session_id).map(|s| s.event_tx.clone())
        };
        if let Some(tx) = tx {
            let _ = tx
                .send(EngineEvent::MessageReceived {
                    session_id: session_id.to_string(),
                    message: Box::new(message),
                })
                .await;
        }
    }

    async fn event_tx(&self, session_id: &str) -> Option<mpsc::Sender<EngineEvent>> {
        let guard = self.sessions.read().await;
        guard.get(session_id).map(|s| s.event_tx.clone())
    }

    /// Ring the session's number with a fake 1:1 call.
    pub async fn simulate_incoming_call(&self, session_id: &str, call: IncomingCallInfo) {
        self.calls.write().await.insert(
            (session_id.to_string(), call.call_id.clone()),
            MockCall {
                state: MockCallState::Ringing,
                audio: None,
            },
        );
        if let Some(tx) = self.event_tx(session_id).await {
            let _ = tx
                .send(EngineEvent::CallIncoming {
                    session_id: session_id.to_string(),
                    call,
                })
                .await;
        }
    }

    /// The fake caller hangs up, gives up, or the media fails.
    pub async fn simulate_call_ended(
        &self,
        session_id: &str,
        call_id: &str,
        reason: CallEndReason,
    ) {
        if let Some(call) = self
            .calls
            .write()
            .await
            .get_mut(&(session_id.to_string(), call_id.to_string()))
        {
            call.state = MockCallState::Ended;
            call.audio = None;
        }
        if let Some(tx) = self.event_tx(session_id).await {
            let _ = tx
                .send(EngineEvent::CallEnded {
                    session_id: session_id.to_string(),
                    call_id: call_id.to_string(),
                    reason,
                })
                .await;
        }
    }

    /// Make every later `accept_call` take this long, like a slow relay handshake.
    pub fn set_accept_delay(&self, delay: std::time::Duration) {
        *self.accept_delay.lock().unwrap() = delay;
    }

    /// The fake caller hangs up while the next `accept_call` for this call is running.
    pub fn hang_up_during_accept(&self, call_id: &str) {
        self.hangup_during_accept
            .lock()
            .unwrap()
            .insert(call_id.to_string());
    }

    /// Make every later `place_call` take this long after the offer is "sent".
    pub fn set_place_delay(&self, delay: std::time::Duration) {
        *self.place_delay.lock().unwrap() = delay;
    }

    /// Make every later text or media send take this long, like a slow server ack.
    pub fn set_send_delay(&self, delay: std::time::Duration) {
        *self.send_delay.lock().unwrap() = delay;
    }

    /// The next text or media send to start fails with `error`, after the send delay.
    pub fn fail_next_send(&self, error: EngineError) {
        *self.send_failure.lock().unwrap() = Some(error);
    }

    async fn pause_send(&self) -> Result<(), EngineError> {
        let delay = *self.send_delay.lock().unwrap();
        // Taken before the delay, so it belongs to the send that started next.
        let failure = self.send_failure.lock().unwrap().take();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Calls to this number fail as "not on WhatsApp".
    pub fn mark_not_on_whatsapp(&self, phone: &str) {
        self.not_on_whatsapp
            .lock()
            .unwrap()
            .insert(phone.to_string());
    }

    /// The callee of an outgoing call picks up.
    pub async fn simulate_call_answered(&self, session_id: &str, call_id: &str) {
        let _ = self
            .transition_call_keep_audio(
                session_id,
                call_id,
                MockCallState::Calling,
                MockCallState::Active,
            )
            .await;
        if let Some(tx) = self.event_tx(session_id).await {
            let _ = tx
                .send(EngineEvent::CallAnswered {
                    session_id: session_id.to_string(),
                    call_id: call_id.to_string(),
                })
                .await;
        }
    }

    async fn transition_call_keep_audio(
        &self,
        session_id: &str,
        call_id: &str,
        from: MockCallState,
        to: MockCallState,
    ) -> Result<(), EngineError> {
        let mut calls = self.calls.write().await;
        match calls.get_mut(&(session_id.to_string(), call_id.to_string())) {
            Some(call) if call.state == from => {
                call.state = to;
                Ok(())
            }
            _ => Err(EngineError::Protocol(format!(
                "call {call_id} is not {from:?}"
            ))),
        }
    }

    pub async fn call_state(&self, session_id: &str, call_id: &str) -> Option<MockCallState> {
        self.calls
            .read()
            .await
            .get(&(session_id.to_string(), call_id.to_string()))
            .map(|c| c.state)
    }

    /// Audio endpoints of an accepted fake call.
    pub async fn call_audio(&self, session_id: &str, call_id: &str) -> Option<MockCallAudio> {
        self.calls
            .read()
            .await
            .get(&(session_id.to_string(), call_id.to_string()))
            .and_then(|c| c.audio.clone())
    }

    async fn transition_call(
        &self,
        session_id: &str,
        call_id: &str,
        from: &[MockCallState],
        to: MockCallState,
        audio: Option<MockCallAudio>,
    ) -> Result<(), EngineError> {
        let mut calls = self.calls.write().await;
        let Some(call) = calls.get_mut(&(session_id.to_string(), call_id.to_string())) else {
            return Err(EngineError::Protocol(format!("unknown call {call_id}")));
        };
        if !from.contains(&call.state) {
            return Err(EngineError::Protocol(format!(
                "call {call_id} is {:?}",
                call.state
            )));
        }
        call.state = to;
        call.audio = audio;
        Ok(())
    }

    pub async fn simulate_qr_expired(&self, session_id: &str) {
        let tx = {
            let mut guard = self.sessions.write().await;
            if let Some(s) = guard.get_mut(session_id) {
                s.status = SessionConnectionState::Disconnected;
                s.qr = None;
                Some(s.event_tx.clone())
            } else {
                None
            }
        };
        if let Some(tx) = tx {
            let _ = tx
                .send(EngineEvent::StatusChanged {
                    session_id: session_id.to_string(),
                    status: SessionConnectionState::Disconnected,
                    phone_number: None,
                    jid: None,
                    reason: Some("qr_expired".to_string()),
                })
                .await;
        }
    }
}

#[async_trait]
impl WhatsAppEngine for MockWhatsAppEngine {
    async fn start_session(
        &self,
        session_id: &str,
        event_tx: mpsc::Sender<EngineEvent>,
    ) -> Result<(), EngineError> {
        let qr = QrPayload {
            code: format!("mock-qr-{session_id}"),
            expires_at: Utc::now() + Duration::seconds(60),
        };
        {
            let mut guard = self.sessions.write().await;
            guard.insert(
                session_id.to_string(),
                MockSessionState {
                    status: SessionConnectionState::PairingRequired,
                    qr: Some(qr.clone()),
                    pair_code: None,
                    event_tx: event_tx.clone(),
                },
            );
        }
        let _ = event_tx
            .send(EngineEvent::QrUpdated {
                session_id: session_id.to_string(),
                qr,
            })
            .await;
        let _ = event_tx
            .send(EngineEvent::StatusChanged {
                session_id: session_id.to_string(),
                status: SessionConnectionState::PairingRequired,
                phone_number: None,
                jid: None,
                reason: None,
            })
            .await;
        Ok(())
    }

    async fn stop_session(&self, session_id: &str) -> Result<(), EngineError> {
        let mut guard = self.sessions.write().await;
        if let Some(s) = guard.get_mut(session_id) {
            s.status = SessionConnectionState::Disconnected;
        }
        Ok(())
    }

    async fn logout_session(&self, session_id: &str) -> Result<(), EngineError> {
        let tx = {
            let mut guard = self.sessions.write().await;
            let Some(s) = guard.get_mut(session_id) else {
                return Err(EngineError::SessionNotFound(session_id.to_string()));
            };
            s.status = SessionConnectionState::LoggedOut;
            s.qr = None;
            s.pair_code = None;
            s.event_tx.clone()
        };
        let _ = tx
            .send(EngineEvent::StatusChanged {
                session_id: session_id.to_string(),
                status: SessionConnectionState::LoggedOut,
                phone_number: None,
                jid: None,
                reason: Some("logout".to_string()),
            })
            .await;
        Ok(())
    }

    async fn get_status(&self, session_id: &str) -> Result<SessionConnectionState, EngineError> {
        let guard = self.sessions.read().await;
        guard
            .get(session_id)
            .map(|s| s.status)
            .ok_or_else(|| EngineError::SessionNotFound(session_id.to_string()))
    }

    async fn get_qr(&self, session_id: &str) -> Result<Option<QrPayload>, EngineError> {
        let guard = self.sessions.read().await;
        guard
            .get(session_id)
            .map(|s| s.qr.clone())
            .ok_or_else(|| EngineError::SessionNotFound(session_id.to_string()))
    }

    async fn request_pair_code(
        &self,
        session_id: &str,
        phone_number: &str,
    ) -> Result<PairCodePayload, EngineError> {
        let digits: String = phone_number
            .chars()
            .filter(|c| c.is_ascii_digit())
            .collect();
        if digits.len() < 8 || digits.len() > 15 {
            return Err(EngineError::InvalidRecipient(
                "phone_number must contain 8 to 15 digits including country code".into(),
            ));
        }
        let mut guard = self.sessions.write().await;
        let Some(s) = guard.get_mut(session_id) else {
            return Err(EngineError::SessionNotFound(session_id.to_string()));
        };
        if s.status == SessionConnectionState::Connected {
            return Err(EngineError::Protocol("session is already connected".into()));
        }
        let code = "K7QX2M9P".to_string();
        let payload = PairCodePayload {
            formatted_code: format_pair_code(&code),
            code,
            expires_at: Utc::now() + Duration::seconds(180),
        };
        s.pair_code = Some(payload.clone());
        Ok(payload)
    }

    async fn get_pair_code(
        &self,
        session_id: &str,
    ) -> Result<Option<PairCodePayload>, EngineError> {
        let guard = self.sessions.read().await;
        let Some(s) = guard.get(session_id) else {
            return Err(EngineError::SessionNotFound(session_id.to_string()));
        };
        Ok(s.pair_code.clone().filter(|p| p.expires_at > Utc::now()))
    }

    async fn send_text(
        &self,
        session_id: &str,
        params: SendTextParams,
    ) -> Result<SendResult, EngineError> {
        let status = self.get_status(session_id).await?;
        if status != SessionConnectionState::Connected {
            return Err(EngineError::NotConnected(session_id.to_string()));
        }
        if params.to.trim().is_empty() {
            return Err(EngineError::InvalidRecipient("empty recipient".to_string()));
        }
        self.pause_send().await?;
        self.sent_texts
            .write()
            .await
            .push((session_id.to_string(), params));
        Ok(SendResult {
            external_message_id: format!("wamid.{}", uuid::Uuid::now_v7()),
        })
    }

    async fn send_media(
        &self,
        session_id: &str,
        params: SendMediaParams,
    ) -> Result<SendResult, EngineError> {
        let status = self.get_status(session_id).await?;
        if status != SessionConnectionState::Connected {
            return Err(EngineError::NotConnected(session_id.to_string()));
        }
        if params.to.trim().is_empty() {
            return Err(EngineError::InvalidRecipient("empty recipient".to_string()));
        }
        self.pause_send().await?;
        self.sent_media
            .write()
            .await
            .push((session_id.to_string(), params));
        Ok(SendResult {
            external_message_id: format!("wamid.{}", uuid::Uuid::now_v7()),
        })
    }

    async fn mark_read(
        &self,
        session_id: &str,
        _chat_jid: &str,
        _sender_jid: Option<&str>,
        _message_ids: &[String],
    ) -> Result<(), EngineError> {
        let status = self.get_status(session_id).await?;
        if status != SessionConnectionState::Connected {
            return Err(EngineError::NotConnected(session_id.to_string()));
        }
        Ok(())
    }

    async fn accept_call(
        &self,
        session_id: &str,
        call_id: &str,
        audio: CallAudioPorts,
    ) -> Result<(), EngineError> {
        if self.get_status(session_id).await? != SessionConnectionState::Connected {
            return Err(EngineError::NotConnected(session_id.to_string()));
        }
        let delay = *self.accept_delay.lock().unwrap();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        if self.hangup_during_accept.lock().unwrap().remove(call_id) {
            let _ = self
                .transition_call(
                    session_id,
                    call_id,
                    &[MockCallState::Ringing],
                    MockCallState::Ended,
                    None,
                )
                .await;
            return Err(EngineError::CallEnded(CallEndReason::HangupRemote));
        }
        let audio = MockCallAudio {
            to_caller: audio.outbound,
            from_caller: audio.inbound,
        };
        self.transition_call(
            session_id,
            call_id,
            &[MockCallState::Ringing],
            MockCallState::Active,
            Some(audio),
        )
        .await
    }

    async fn reject_call(&self, session_id: &str, call_id: &str) -> Result<(), EngineError> {
        self.transition_call(
            session_id,
            call_id,
            &[MockCallState::Ringing],
            MockCallState::Rejected,
            None,
        )
        .await
    }

    async fn end_call(&self, session_id: &str, call_id: &str) -> Result<(), EngineError> {
        let _ = self
            .transition_call(
                session_id,
                call_id,
                &[
                    MockCallState::Ringing,
                    MockCallState::Calling,
                    MockCallState::Active,
                ],
                MockCallState::Ended,
                None,
            )
            .await;
        Ok(())
    }

    async fn place_call(
        &self,
        session_id: &str,
        to: &str,
        audio: CallAudioPorts,
    ) -> Result<String, EngineError> {
        if self.get_status(session_id).await? != SessionConnectionState::Connected {
            return Err(EngineError::NotConnected(session_id.to_string()));
        }
        if self.not_on_whatsapp.lock().unwrap().contains(to) {
            return Err(EngineError::NotOnWhatsApp(
                "the number has no WhatsApp account".into(),
            ));
        }
        let n = self
            .next_outgoing
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        let call_id = format!("OUT-{n}");
        self.calls.write().await.insert(
            (session_id.to_string(), call_id.clone()),
            MockCall {
                state: MockCallState::Calling,
                audio: Some(MockCallAudio {
                    to_caller: audio.outbound,
                    from_caller: audio.inbound,
                }),
            },
        );
        let delay = *self.place_delay.lock().unwrap();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        self.placed_calls.write().await.push((
            session_id.to_string(),
            to.to_string(),
            call_id.clone(),
        ));
        Ok(call_id)
    }

    async fn resolve_contact(
        &self,
        session_id: &str,
        jid_or_phone: &str,
    ) -> Result<crate::engines::whatsapp::ContactInfo, EngineError> {
        let status = self.get_status(session_id).await?;
        if status != SessionConnectionState::Connected {
            return Err(EngineError::NotConnected(session_id.to_string()));
        }
        let trimmed = jid_or_phone.trim();
        let (jid, lid, phone_number) = if trimmed.ends_with("@lid") {
            (trimmed.to_string(), Some(trimmed.to_string()), None)
        } else if let Some((user, server)) = trimmed.split_once('@') {
            let digits: String = user.chars().filter(|c| c.is_ascii_digit()).collect();
            let pn = if server.eq_ignore_ascii_case("s.whatsapp.net") && digits.len() >= 7 {
                Some(digits)
            } else {
                None
            };
            (trimmed.to_string(), None, pn)
        } else {
            let digits: String = trimmed.chars().filter(|c| c.is_ascii_digit()).collect();
            let jid = format!("{digits}@s.whatsapp.net");
            (
                jid,
                None,
                if digits.len() >= 7 {
                    Some(digits)
                } else {
                    None
                },
            )
        };
        Ok(crate::engines::whatsapp::ContactInfo {
            query: trimmed.to_string(),
            jid,
            lid,
            phone_number,
            full_name: None,
            first_name: None,
            push_name: None,
        })
    }
}
