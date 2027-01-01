use crate::core::idempotency;
use crate::core::sessions::SessionError;
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use bytes::Bytes;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::api::AppState;
use crate::api::error::ApiError;
use crate::engines::whatsapp::{ChatPresenceState, MediaKind};
use crate::storage::database::messages::MessageRecord;

#[derive(Debug, Deserialize)]
pub struct SendTextRequest {
    #[serde(alias = "chat_jid")]
    pub to: String,
    pub text: String,
    pub reply_to_message_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct SendMediaRequest {
    #[serde(alias = "chat_jid")]
    pub to: String,
    pub media_type: MediaKind,
    pub mime_type: Option<String>,
    pub filename: Option<String>,
    pub caption: Option<String>,
    pub data_base64: Option<String>,
    pub media_url: Option<String>,
    #[serde(default)]
    pub as_voice_note: bool,
    pub reply_to_message_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct SendReactionRequest {
    #[serde(alias = "to")]
    pub chat_jid: String,
    pub message_id: String,
    pub emoji: String,
    #[serde(default)]
    pub from_me: bool,
    pub participant: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct SendChatPresenceRequest {
    #[serde(alias = "to")]
    pub chat_jid: String,
    pub state: ChatPresenceState,
}

#[derive(Debug, Deserialize)]
pub struct SendLocationRequest {
    #[serde(alias = "chat_jid")]
    pub to: String,
    pub latitude: f64,
    pub longitude: f64,
    pub name: Option<String>,
    pub address: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct SendContactRequest {
    #[serde(alias = "chat_jid")]
    pub to: String,
    pub display_name: String,
    pub phone_number: Option<String>,
    pub vcard: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct EditMessageRequest {
    #[serde(alias = "to")]
    pub chat_jid: String,
    pub text: String,
}

#[derive(Debug, Deserialize)]
pub struct RevokeMessageQuery {
    #[serde(alias = "to")]
    pub chat_jid: String,
}

#[derive(Debug, Deserialize)]
pub struct CheckWhatsAppRequest {
    pub phones: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct ProfilePictureQuery {
    #[serde(default)]
    pub preview: bool,
}

#[derive(Debug, Deserialize)]
pub struct MarkReadRequest {
    #[serde(alias = "to")]
    pub chat_jid: String,
    pub sender_jid: Option<String>,
    #[serde(default)]
    pub message_ids: Vec<String>,
}

pub async fn send_text(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<SendTextRequest>,
) -> Result<Response, ApiError> {
    let idempotency_key = extract_idempotency_key(&headers);
    let req_hash = hash_request(&format!(
        "text:{}:{}:{}",
        body.to,
        body.text,
        body.reply_to_message_id.as_deref().unwrap_or("")
    ));

    let sessions = state.sessions.clone();
    let sid = session_id.clone();
    let send = async move {
        sessions
            .send_text_with_reply(
                &sid,
                &body.to,
                &body.text,
                body.reply_to_message_id.as_deref(),
            )
            .await
    };

    let message = match idempotency_key {
        Some(ref key) => {
            idempotency::once(&state.db, key, &session_id, &req_hash, None, send).await?
        }
        None => send.await?,
    };

    Ok((StatusCode::CREATED, Json(message)).into_response())
}

pub async fn send_media(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<SendMediaRequest>,
) -> Result<Response, ApiError> {
    let idempotency_key = extract_idempotency_key(&headers);
    let source_sig = body
        .media_url
        .as_deref()
        .map(|u| format!("url:{u}"))
        .or_else(|| {
            body.data_base64
                .as_deref()
                .map(|b| format!("b64:{}", b.len()))
        })
        .unwrap_or_default();
    let req_hash = idempotency::media_hash(
        &body.to,
        body.media_type,
        body.mime_type.as_deref(),
        body.filename.as_deref(),
        body.caption.as_deref(),
        body.media_url.as_deref(),
        body.data_base64.as_deref(),
        body.as_voice_note,
        body.reply_to_message_id.as_deref(),
    );
    // As recorded before the content was compared.
    let earlier_hash = hash_request(&format!(
        "media:{}:{}:{}:{}:{}:{}",
        body.to,
        body.media_type.as_str(),
        body.mime_type.as_deref().unwrap_or(""),
        source_sig,
        body.as_voice_note,
        body.reply_to_message_id.as_deref().unwrap_or("")
    ));

    let sessions = state.sessions.clone();
    let sid = session_id.clone();
    let send = async move {
        let (raw_bytes, inferred_mime, inferred_name) =
            match (body.media_url.as_deref(), body.data_base64.as_deref()) {
                (Some(url), _) if !url.trim().is_empty() => {
                    sessions.fetch_media_from_url(url).await?
                }
                (_, Some(b64)) if !b64.trim().is_empty() => {
                    let decoded = base64::engine::general_purpose::STANDARD
                        .decode(b64.trim())
                        .map_err(|e| {
                            SessionError::BadRequest(format!("invalid base64 payload: {e}"))
                        })?;
                    (Bytes::from(decoded), None, None)
                }
                _ => {
                    return Err(SessionError::BadRequest(
                        "either media_url or data_base64 is required".into(),
                    ));
                }
            };

        let effective_filename = body
            .filename
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .or(inferred_name);
        let effective_mime = body
            .mime_type
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .or(inferred_mime)
            .or_else(|| {
                effective_filename
                    .as_deref()
                    .and_then(|f| mime_guess::from_path(f).first())
                    .map(|m| m.to_string())
            })
            .unwrap_or_else(|| match body.media_type {
                MediaKind::Image => "image/jpeg".to_string(),
                MediaKind::Video => "video/mp4".to_string(),
                MediaKind::Audio => "audio/ogg".to_string(),
                MediaKind::Document => "application/octet-stream".to_string(),
                MediaKind::Sticker => "image/webp".to_string(),
            });

        sessions
            .send_media_with_options(
                &sid,
                &body.to,
                body.media_type,
                &effective_mime,
                effective_filename.as_deref(),
                body.caption.as_deref(),
                raw_bytes,
                body.as_voice_note,
                body.reply_to_message_id.as_deref(),
            )
            .await
    };

    let message = match idempotency_key {
        Some(ref key) => {
            let earlier = Some(earlier_hash.as_str());
            idempotency::once(&state.db, key, &session_id, &req_hash, earlier, send).await?
        }
        None => send.await?,
    };

    Ok((StatusCode::CREATED, Json(message)).into_response())
}

pub async fn send_reaction(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    Json(body): Json<SendReactionRequest>,
) -> Result<(StatusCode, Json<serde_json::Value>), ApiError> {
    let external_id = state
        .sessions
        .send_reaction(
            &session_id,
            &body.chat_jid,
            &body.message_id,
            &body.emoji,
            body.from_me,
            body.participant.as_deref(),
        )
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::json!({
            "session_id": session_id,
            "chat_jid": body.chat_jid,
            "target_message_id": body.message_id,
            "emoji": body.emoji,
            "external_id": external_id,
        })),
    ))
}

pub async fn send_chat_presence(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    Json(body): Json<SendChatPresenceRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .sessions
        .send_chat_presence(&session_id, &body.chat_jid, body.state)
        .await?;
    Ok(Json(serde_json::json!({
        "session_id": session_id,
        "chat_jid": body.chat_jid,
        "state": body.state,
    })))
}

pub async fn subscribe_presence(
    State(state): State<AppState>,
    Path((session_id, jid)): Path<(String, String)>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state.sessions.subscribe_presence(&session_id, &jid).await?;
    Ok(Json(serde_json::json!({
        "session_id": session_id,
        "jid": jid,
        "subscribed": true,
    })))
}

pub async fn send_location(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    Json(body): Json<SendLocationRequest>,
) -> Result<(StatusCode, Json<MessageRecord>), ApiError> {
    let message = state
        .sessions
        .send_location(
            &session_id,
            &body.to,
            body.latitude,
            body.longitude,
            body.name.as_deref(),
            body.address.as_deref(),
        )
        .await?;
    Ok((StatusCode::CREATED, Json(message)))
}

pub async fn send_contact(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    Json(body): Json<SendContactRequest>,
) -> Result<(StatusCode, Json<MessageRecord>), ApiError> {
    let message = state
        .sessions
        .send_contact(
            &session_id,
            &body.to,
            &body.display_name,
            body.phone_number.as_deref(),
            body.vcard.as_deref(),
        )
        .await?;
    Ok((StatusCode::CREATED, Json(message)))
}

pub async fn edit_message(
    State(state): State<AppState>,
    Path((session_id, external_message_id)): Path<(String, String)>,
    Json(body): Json<EditMessageRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let edit_id = state
        .sessions
        .edit_message(
            &session_id,
            &body.chat_jid,
            &external_message_id,
            &body.text,
        )
        .await?;
    Ok(Json(serde_json::json!({
        "session_id": session_id,
        "chat_jid": body.chat_jid,
        "message_id": external_message_id,
        "edit_id": edit_id,
        "status": "edited",
    })))
}

pub async fn revoke_message(
    State(state): State<AppState>,
    Path((session_id, external_message_id)): Path<(String, String)>,
    Query(query): Query<RevokeMessageQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .sessions
        .revoke_message(&session_id, &query.chat_jid, &external_message_id)
        .await?;
    Ok(Json(serde_json::json!({
        "session_id": session_id,
        "chat_jid": query.chat_jid,
        "message_id": external_message_id,
        "status": "revoked",
    })))
}

pub async fn check_whatsapp(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    Json(body): Json<CheckWhatsAppRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let results = state
        .sessions
        .is_on_whatsapp(&session_id, &body.phones)
        .await?;
    Ok(Json(serde_json::json!({
        "session_id": session_id,
        "results": results,
    })))
}

pub async fn get_profile_picture(
    State(state): State<AppState>,
    Path((session_id, jid)): Path<(String, String)>,
    Query(query): Query<ProfilePictureQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let picture = state
        .sessions
        .get_profile_picture(&session_id, &jid, query.preview)
        .await?;
    Ok(Json(serde_json::json!({
        "session_id": session_id,
        "jid": jid,
        "picture": picture,
    })))
}

pub async fn list_groups(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let groups = state.sessions.list_groups(&session_id).await?;
    Ok(Json(serde_json::json!({
        "session_id": session_id,
        "groups": groups,
    })))
}

pub async fn get_group_info(
    State(state): State<AppState>,
    Path((session_id, group_jid)): Path<(String, String)>,
) -> Result<Json<crate::engines::whatsapp::GroupInfoView>, ApiError> {
    let group = state
        .sessions
        .get_group_info(&session_id, &group_jid)
        .await?;
    Ok(Json(group))
}

pub async fn get_media(
    State(state): State<AppState>,
    Path(media_id): Path<String>,
) -> Result<Response, ApiError> {
    let (record, bytes) = state.sessions.get_media_bytes(&media_id).await?;
    let mut headers = HeaderMap::new();
    if let Ok(ct) = header::HeaderValue::from_str(&record.mime_type) {
        headers.insert(header::CONTENT_TYPE, ct);
    }
    if let Some(ref name) = record.filename {
        let safe = name.replace(['"', '\\', '\r', '\n'], "_");
        if let Ok(cd) = header::HeaderValue::from_str(&format!("inline; filename=\"{safe}\"")) {
            headers.insert(header::CONTENT_DISPOSITION, cd);
        }
    }
    headers.insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("private, max-age=86400"),
    );
    Ok((StatusCode::OK, headers, bytes).into_response())
}

pub async fn mark_read(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    Json(body): Json<MarkReadRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let marked_count = state
        .sessions
        .mark_read(
            &session_id,
            &body.chat_jid,
            body.sender_jid.as_deref(),
            body.message_ids,
        )
        .await?;
    Ok(Json(serde_json::json!({
        "session_id": session_id,
        "chat_jid": body.chat_jid,
        "marked_count": marked_count,
    })))
}

#[derive(Debug, Deserialize)]
pub struct ListContactsQuery {
    pub q: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct SaveContactRequest {
    pub full_name: Option<String>,
    pub first_name: Option<String>,
    #[serde(default = "default_true")]
    pub save_on_primary_addressbook: bool,
}

fn default_true() -> bool {
    true
}

pub async fn list_contacts(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    Query(query): Query<ListContactsQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let contacts = state
        .sessions
        .list_contacts(&session_id, query.q.as_deref(), query.limit.unwrap_or(100))
        .await?;
    Ok(Json(serde_json::json!({
        "session_id": session_id,
        "contacts": contacts,
    })))
}

pub async fn save_contact(
    State(state): State<AppState>,
    Path((session_id, jid)): Path<(String, String)>,
    Json(body): Json<SaveContactRequest>,
) -> Result<Json<crate::storage::database::contacts::ContactRecord>, ApiError> {
    let rec = state
        .sessions
        .save_contact(
            &session_id,
            &jid,
            body.full_name.as_deref(),
            body.first_name.as_deref(),
            body.save_on_primary_addressbook,
        )
        .await?;
    Ok(Json(rec))
}

pub async fn sync_contacts(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let (backfilled, total_contacts) = state.sessions.sync_contacts(&session_id).await?;
    Ok(Json(serde_json::json!({
        "session_id": session_id,
        "backfilled_from_history": backfilled,
        "total_contacts": total_contacts,
        "status": "synced",
    })))
}

pub async fn get_contact(
    State(state): State<AppState>,
    Path((session_id, jid)): Path<(String, String)>,
) -> Result<Json<crate::engines::whatsapp::ContactInfo>, ApiError> {
    let contact = state.sessions.get_contact(&session_id, &jid).await?;
    Ok(Json(contact))
}

pub async fn get_message(
    State(state): State<AppState>,
    Path(message_id): Path<String>,
) -> Result<Json<MessageRecord>, ApiError> {
    let message = state.sessions.get_message(&message_id).await?;
    Ok(Json(message))
}

fn extract_idempotency_key(headers: &HeaderMap) -> Option<String> {
    headers
        .get("Idempotency-Key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(ToString::to_string)
}

fn hash_request(input: &str) -> String {
    let mut h = Sha256::new();
    h.update(input.as_bytes());
    hex::encode(h.finalize())
}
