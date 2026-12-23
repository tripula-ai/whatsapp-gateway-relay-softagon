pub mod mock;
mod vcard;
pub mod whatsapp_rust_adapter;
mod whatsapp_rust_calls;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::mpsc;

#[derive(Debug, Error)]
pub enum EngineError {
    #[error("session not found: {0}")]
    SessionNotFound(String),
    #[error("session not connected: {0}")]
    NotConnected(String),
    #[error("invalid recipient: {0}")]
    InvalidRecipient(String),
    #[error("media operation failed: {0}")]
    Media(String),
    #[error("protocol engine error: {0}")]
    Protocol(String),
    /// The call ended (for example the caller hung up) while the engine was acting on it.
    #[error("call already ended: {}", .0.as_str())]
    CallEnded(CallEndReason),
    /// The phone number has no WhatsApp account.
    #[error("not on WhatsApp: {0}")]
    NotOnWhatsApp(String),
}

impl EngineError {
    /// A short name for logs, without the message (which may carry a JID or number).
    pub fn kind(&self) -> &'static str {
        match self {
            Self::SessionNotFound(_) => "session_not_found",
            Self::NotConnected(_) => "not_connected",
            Self::InvalidRecipient(_) => "invalid_recipient",
            Self::Media(_) => "media",
            Self::Protocol(_) => "protocol",
            Self::CallEnded(_) => "call_ended",
            Self::NotOnWhatsApp(_) => "not_on_whatsapp",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionConnectionState {
    Created,
    PairingRequired,
    Connecting,
    Connected,
    Disconnected,
    LoggedOut,
    Error,
}

impl SessionConnectionState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::PairingRequired => "pairing_required",
            Self::Connecting => "connecting",
            Self::Connected => "connected",
            Self::Disconnected => "disconnected",
            Self::LoggedOut => "logged_out",
            Self::Error => "error",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QrPayload {
    pub code: String,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PairCodePayload {
    pub code: String,
    pub formatted_code: String,
    pub expires_at: DateTime<Utc>,
}

pub fn format_pair_code(raw: &str) -> String {
    let clean: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_uppercase())
        .collect();
    if clean.len() == 8 {
        format!("{}-{}", &clean[..4], &clean[4..])
    } else {
        clean
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaKind {
    Image,
    Video,
    Audio,
    Document,
    Sticker,
}

impl MediaKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Image => "image",
            Self::Video => "video",
            Self::Audio => "audio",
            Self::Document => "document",
            Self::Sticker => "sticker",
        }
    }
}

#[derive(Debug, Clone)]
pub struct InboundMedia {
    pub kind: MediaKind,
    pub mime_type: String,
    pub filename: Option<String>,
    pub bytes: Bytes,
    pub is_voice_note: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuotedMessage {
    pub stanza_id: Option<String>,
    pub participant: Option<String>,
    pub text: Option<String>,
}

#[derive(Debug, Clone)]
pub struct InboundMessage {
    pub external_id: String,
    pub chat_jid: String,
    pub chat_lid: Option<String>,
    pub sender_jid: Option<String>,
    pub sender_name: Option<String>,
    pub sender_phone: Option<String>,
    pub from_me: bool,
    pub is_group: bool,
    pub is_history_sync: bool,
    pub quoted: Option<QuotedMessage>,
    pub message_type: String,
    pub text_body: Option<String>,
    pub caption: Option<String>,
    pub media: Option<InboundMedia>,
    pub timestamp: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub enum EngineEvent {
    QrUpdated {
        session_id: String,
        qr: QrPayload,
    },
    StatusChanged {
        session_id: String,
        status: SessionConnectionState,
        phone_number: Option<String>,
        jid: Option<String>,
        reason: Option<String>,
    },
    MessageReceived {
        session_id: String,
        message: Box<InboundMessage>,
    },
    MessageAck {
        session_id: String,
        external_id: String,
        chat_jid: String,
        ack_status: String,
    },
    GroupUpdated {
        session_id: String,
        group_jid: String,
        action: String,
        details: serde_json::Value,
    },
    PresenceUpdated {
        session_id: String,
        chat_jid: String,
        sender_jid: Option<String>,
        state: String,
        last_seen: Option<DateTime<Utc>>,
    },
    MessageEdited {
        session_id: String,
        chat_jid: String,
        external_id: String,
        new_text: String,
        timestamp: DateTime<Utc>,
    },
    MessageRevoked {
        session_id: String,
        chat_jid: String,
        external_id: String,
        sender_jid: Option<String>,
        timestamp: DateTime<Utc>,
    },
    ContactSynced {
        session_id: String,
        jid: String,
        lid: Option<String>,
        phone_number: Option<String>,
        full_name: Option<String>,
        first_name: Option<String>,
        push_name: Option<String>,
    },
    /// A 1:1 call is ringing on this session's number.
    CallIncoming {
        session_id: String,
        call: IncomingCallInfo,
    },
    /// An outgoing call was answered and its media is connected.
    CallAnswered {
        session_id: String,
        call_id: String,
    },
    /// A call the engine reported earlier ended on its own (the caller hung up, gave up,
    /// another device answered, or the media path failed).
    CallEnded {
        session_id: String,
        call_id: String,
        reason: CallEndReason,
    },
}

/// What the relay knows about a ringing call.
#[derive(Debug, Clone)]
pub struct IncomingCallInfo {
    pub call_id: String,
    /// Caller JID as WhatsApp addressed the call (often a `@lid`).
    pub from: String,
    /// Caller phone number, digits only, when WhatsApp shared it.
    pub from_phone: Option<String>,
    /// Caller's WhatsApp display name, when present.
    pub from_name: Option<String>,
    pub is_video: bool,
    pub at: DateTime<Utc>,
}

/// Why a call ended. Serialized as the `reason` of the `call.ended` webhook.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CallEndReason {
    HangupRemote,
    HangupLocal,
    Rejected,
    Missed,
    Error,
    EndedElsewhere,
    /// The session the call belonged to was logged out, deleted, reconnected or disconnected.
    SessionClosed,
    /// An outgoing call rang out: nobody answered before the relay gave up.
    NoAnswer,
    /// An outgoing call reached a callee who is on another call. Reserved: whatsapp-rust 0.8
    /// reports `busy` per callee device and does not expose how many devices ring, so the relay
    /// cannot tell a busy callee from one busy companion device and reports `no_answer` instead.
    Busy,
    /// An outgoing call could not be set up (offer or media failed before an answer).
    Failed,
}

impl CallEndReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::HangupRemote => "hangup_remote",
            Self::HangupLocal => "hangup_local",
            Self::Rejected => "rejected",
            Self::Missed => "missed",
            Self::Error => "error",
            Self::EndedElsewhere => "ended_elsewhere",
            Self::SessionClosed => "session_closed",
            Self::NoAnswer => "no_answer",
            Self::Busy => "busy",
            Self::Failed => "failed",
        }
    }
}

/// The audio endpoints of an accepted call, in the media engine's own frame format:
/// mono i16 PCM at 16 kHz, 960 samples (60 ms) per frame.
pub struct CallAudioPorts {
    /// Frames to send to the caller. The relay paces them in real time.
    pub outbound: async_channel::Receiver<Vec<i16>>,
    /// Decoded frames of the caller's voice. The engine drops a frame when this is full.
    pub inbound: async_channel::Sender<Vec<i16>>,
}

#[derive(Debug, Clone)]
pub struct SendTextParams {
    pub to: String,
    pub text: String,
    pub reply_to_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SendMediaParams {
    pub to: String,
    pub kind: MediaKind,
    pub mime_type: String,
    pub filename: Option<String>,
    pub caption: Option<String>,
    pub data: Bytes,
    pub as_voice_note: bool,
    pub reply_to_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SendReactionParams {
    pub chat_jid: String,
    pub message_external_id: String,
    pub emoji: String,
    pub from_me: bool,
    pub participant: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SendLocationParams {
    pub to: String,
    pub latitude: f64,
    pub longitude: f64,
    pub name: Option<String>,
    pub address: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SendContactParams {
    pub to: String,
    pub display_name: String,
    pub vcard: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChatPresenceState {
    Composing,
    Recording,
    Paused,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfilePictureInfo {
    pub id: String,
    pub url: String,
    pub direct_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WhatsAppCheckResult {
    pub jid: String,
    pub phone_number: Option<String>,
    pub is_registered: bool,
    pub is_business: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupParticipantInfo {
    pub jid: String,
    pub phone_number: Option<String>,
    pub is_admin: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupInfoView {
    pub jid: String,
    pub subject: String,
    pub participant_count: usize,
    pub participants: Vec<GroupParticipantInfo>,
}

#[derive(Debug, Clone)]
pub struct SendResult {
    pub external_message_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContactInfo {
    pub query: String,
    pub jid: String,
    pub lid: Option<String>,
    pub phone_number: Option<String>,
    pub full_name: Option<String>,
    pub first_name: Option<String>,
    pub push_name: Option<String>,
}

#[async_trait]
pub trait WhatsAppEngine: Send + Sync {
    async fn start_session(
        &self,
        session_id: &str,
        event_tx: mpsc::Sender<EngineEvent>,
    ) -> Result<(), EngineError>;

    async fn stop_session(&self, session_id: &str) -> Result<(), EngineError>;

    async fn logout_session(&self, session_id: &str) -> Result<(), EngineError>;

    async fn delete_session_data(&self, _session_id: &str) -> Result<(), EngineError> {
        Ok(())
    }

    async fn get_status(&self, session_id: &str) -> Result<SessionConnectionState, EngineError>;

    async fn get_qr(&self, session_id: &str) -> Result<Option<QrPayload>, EngineError>;

    async fn request_pair_code(
        &self,
        _session_id: &str,
        _phone_number: &str,
    ) -> Result<PairCodePayload, EngineError> {
        Err(EngineError::Protocol(
            "pair code authentication is not supported by this engine".into(),
        ))
    }

    async fn get_pair_code(
        &self,
        _session_id: &str,
    ) -> Result<Option<PairCodePayload>, EngineError> {
        Ok(None)
    }

    async fn send_text(
        &self,
        session_id: &str,
        params: SendTextParams,
    ) -> Result<SendResult, EngineError>;

    async fn send_media(
        &self,
        session_id: &str,
        params: SendMediaParams,
    ) -> Result<SendResult, EngineError>;

    async fn mark_read(
        &self,
        _session_id: &str,
        _chat_jid: &str,
        _sender_jid: Option<&str>,
        _message_ids: &[String],
    ) -> Result<(), EngineError> {
        Ok(())
    }

    async fn resolve_contact(
        &self,
        _session_id: &str,
        jid_or_phone: &str,
    ) -> Result<ContactInfo, EngineError> {
        Ok(ContactInfo {
            query: jid_or_phone.to_string(),
            jid: jid_or_phone.to_string(),
            lid: None,
            phone_number: None,
            full_name: None,
            first_name: None,
            push_name: None,
        })
    }

    async fn save_contact(
        &self,
        _session_id: &str,
        jid_or_phone: &str,
        _full_name: Option<&str>,
        _first_name: Option<&str>,
        _save_on_primary_addressbook: bool,
    ) -> Result<String, EngineError> {
        let digits: String = jid_or_phone
            .chars()
            .filter(|c| c.is_ascii_digit())
            .collect();
        Ok(if jid_or_phone.contains('@') {
            jid_or_phone.to_string()
        } else {
            format!("{digits}@s.whatsapp.net")
        })
    }

    async fn sync_contacts(&self, _session_id: &str) -> Result<(), EngineError> {
        Ok(())
    }

    async fn send_reaction(
        &self,
        _session_id: &str,
        _params: SendReactionParams,
    ) -> Result<SendResult, EngineError> {
        Ok(SendResult {
            external_message_id: format!("wamid.{}", uuid::Uuid::now_v7()),
        })
    }

    async fn send_chat_presence(
        &self,
        _session_id: &str,
        _chat_jid: &str,
        _state: ChatPresenceState,
    ) -> Result<(), EngineError> {
        Ok(())
    }

    async fn subscribe_presence(&self, _session_id: &str, _jid: &str) -> Result<(), EngineError> {
        Ok(())
    }

    async fn send_location(
        &self,
        _session_id: &str,
        _params: SendLocationParams,
    ) -> Result<SendResult, EngineError> {
        Ok(SendResult {
            external_message_id: format!("wamid.{}", uuid::Uuid::now_v7()),
        })
    }

    async fn send_contact(
        &self,
        _session_id: &str,
        _params: SendContactParams,
    ) -> Result<SendResult, EngineError> {
        Ok(SendResult {
            external_message_id: format!("wamid.{}", uuid::Uuid::now_v7()),
        })
    }

    async fn edit_message(
        &self,
        _session_id: &str,
        _chat_jid: &str,
        _external_message_id: &str,
        _new_text: &str,
    ) -> Result<String, EngineError> {
        Ok(format!("wamid.{}", uuid::Uuid::now_v7()))
    }

    async fn revoke_message(
        &self,
        _session_id: &str,
        _chat_jid: &str,
        _external_message_id: &str,
    ) -> Result<(), EngineError> {
        Ok(())
    }

    async fn is_on_whatsapp(
        &self,
        _session_id: &str,
        phones: &[String],
    ) -> Result<Vec<WhatsAppCheckResult>, EngineError> {
        Ok(phones
            .iter()
            .map(|p| WhatsAppCheckResult {
                jid: format!("{p}@s.whatsapp.net"),
                phone_number: Some(p.clone()),
                is_registered: true,
                is_business: false,
            })
            .collect())
    }

    async fn get_profile_picture(
        &self,
        _session_id: &str,
        _jid_or_phone: &str,
        _preview: bool,
    ) -> Result<Option<ProfilePictureInfo>, EngineError> {
        Ok(None)
    }

    async fn list_groups(&self, _session_id: &str) -> Result<Vec<GroupInfoView>, EngineError> {
        Ok(Vec::new())
    }

    async fn get_group_info(
        &self,
        _session_id: &str,
        group_jid: &str,
    ) -> Result<GroupInfoView, EngineError> {
        Ok(GroupInfoView {
            jid: group_jid.to_string(),
            subject: String::new(),
            participant_count: 0,
            participants: Vec::new(),
        })
    }

    /// Answer a ringing call and wire its audio to `audio`.
    async fn accept_call(
        &self,
        _session_id: &str,
        _call_id: &str,
        _audio: CallAudioPorts,
    ) -> Result<(), EngineError> {
        Err(EngineError::Protocol(
            "calls are not supported by this engine".into(),
        ))
    }

    /// Decline a ringing call.
    async fn reject_call(&self, _session_id: &str, _call_id: &str) -> Result<(), EngineError> {
        Err(EngineError::Protocol(
            "calls are not supported by this engine".into(),
        ))
    }

    /// Hang up an answered call. Ending a call the engine no longer knows is not an error.
    async fn end_call(&self, _session_id: &str, _call_id: &str) -> Result<(), EngineError> {
        Ok(())
    }

    /// Ring `to` (digits of a phone number) with a 1:1 voice call and wire its audio to `audio`.
    /// Returns the call id. The engine reports `CallAnswered` once the callee picks up and
    /// `CallEnded` when the call is over. A number without WhatsApp is `NotOnWhatsApp`.
    async fn place_call(
        &self,
        _session_id: &str,
        _to: &str,
        _audio: CallAudioPorts,
    ) -> Result<String, EngineError> {
        Err(EngineError::Protocol(
            "calls are not supported by this engine".into(),
        ))
    }
}
