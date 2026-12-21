//! Voice calls: place / accept / reject / end / list, and the per-call audio WebSocket.

use std::sync::Arc;

use axum::Json;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::Response;
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tracing::{debug, info, warn};

use crate::api::AppState;
use crate::api::error::ApiError;
use crate::core::calls::audio::samples_to_pcm_bytes;
use crate::core::calls::{AcceptedCall, AudioBinding, CallView, PlacedCall};
use crate::engines::whatsapp::CallEndReason;

/// Close code sent to a WebSocket that another connection took over.
const CLOSE_REPLACED: u16 = 4000;
/// Close code sent once the call is over.
const CLOSE_NORMAL: u16 = 1000;

#[derive(Debug, Serialize)]
pub struct ListCallsResponse {
    pub enabled: bool,
    pub calls: Vec<CallView>,
}

#[derive(Debug, Serialize)]
pub struct CallActionResponse {
    pub call_id: String,
    pub status: &'static str,
}

#[derive(Debug, Deserialize)]
pub struct PlaceCallRequest {
    /// E.164 number as digits, without `+`.
    pub to: String,
}

#[derive(Debug, Deserialize)]
struct ControlMessage {
    #[serde(rename = "type")]
    kind: String,
}

pub async fn list_calls(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
) -> Result<Json<ListCallsResponse>, ApiError> {
    state.sessions.get_session(&session_id).await?;
    let calls = state.sessions.calls();
    Ok(Json(ListCallsResponse {
        enabled: calls.enabled(),
        calls: calls.list(&session_id),
    }))
}

/// `POST /v1/sessions/{sid}/calls`: ring a phone number from the session's number.
pub async fn place_call(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    Json(body): Json<PlaceCallRequest>,
) -> Result<(StatusCode, Json<PlacedCall>), ApiError> {
    state.sessions.get_session(&session_id).await?;
    let placed = state
        .sessions
        .calls()
        .place(&session_id, &body.to)
        .await
        .map_err(ApiError::from_place_call)?;
    Ok((StatusCode::CREATED, Json(placed)))
}

pub async fn accept_call(
    State(state): State<AppState>,
    Path((session_id, call_id)): Path<(String, String)>,
) -> Result<Json<AcceptedCall>, ApiError> {
    state.sessions.get_session(&session_id).await?;
    let accepted = state.sessions.calls().accept(&session_id, &call_id).await?;
    Ok(Json(accepted))
}

pub async fn reject_call(
    State(state): State<AppState>,
    Path((session_id, call_id)): Path<(String, String)>,
) -> Result<Json<CallActionResponse>, ApiError> {
    state.sessions.get_session(&session_id).await?;
    state.sessions.calls().reject(&session_id, &call_id).await?;
    Ok(Json(CallActionResponse {
        call_id,
        status: "rejected",
    }))
}

pub async fn end_call(
    State(state): State<AppState>,
    Path((session_id, call_id)): Path<(String, String)>,
) -> Result<Json<CallActionResponse>, ApiError> {
    state.sessions.get_session(&session_id).await?;
    state.sessions.calls().end(&session_id, &call_id).await?;
    Ok(Json(CallActionResponse {
        call_id,
        status: "ended",
    }))
}

/// `GET /v1/sessions/{sid}/calls/{cid}/audio`: raw PCM s16le mono 16 kHz both ways.
pub async fn call_audio(
    State(state): State<AppState>,
    Path((session_id, call_id)): Path<(String, String)>,
    ws: WebSocketUpgrade,
) -> Result<Response, ApiError> {
    state.sessions.get_session(&session_id).await?;
    let calls = Arc::clone(state.sessions.calls());
    // Fail with a plain HTTP error before upgrading when there is nothing to stream.
    calls.audio_media(&session_id, &call_id)?;
    Ok(ws.on_upgrade(move |socket| async move {
        match calls.attach_audio(&session_id, &call_id) {
            Ok(binding) => {
                info!(
                    session_id,
                    call_id,
                    conn = binding.conn_id,
                    "call audio connected"
                );
                run_audio_socket(socket, &binding).await;
                calls.detach_audio(&session_id, &call_id, &binding);
                info!(
                    session_id,
                    call_id,
                    conn = binding.conn_id,
                    "call audio disconnected"
                );
            }
            Err(err) => {
                let mut socket = socket;
                let _ = socket
                    .send(Message::Close(Some(CloseFrame {
                        code: CLOSE_NORMAL,
                        reason: err.to_string().into(),
                    })))
                    .await;
            }
        }
    }))
}

enum Outcome {
    Ended(CallEndReason),
    Replaced,
    ClientGone,
}

async fn run_audio_socket(socket: WebSocket, binding: &AudioBinding) {
    let media = &binding.media;
    let (mut sink, mut stream) = socket.split();
    let mut ended = media.ended();
    let mut conn = media.connection();
    let inbound = media.inbound().clone();
    let mut inbound_open = true;

    // Another socket may have taken over between attach and here.
    if *conn.borrow_and_update() != binding.conn_id {
        let _ = sink
            .send(Message::Close(Some(CloseFrame {
                code: CLOSE_REPLACED,
                reason: "replaced by a newer connection".into(),
            })))
            .await;
        return;
    }

    let outcome = loop {
        tokio::select! {
            biased;
            reason = wait_ended(&mut ended) => break Outcome::Ended(reason),
            changed = conn.changed() => {
                let current = *conn.borrow_and_update();
                if changed.is_err() || current != binding.conn_id {
                    break Outcome::Replaced;
                }
            }
            frame = inbound.recv(), if inbound_open => match frame {
                Ok(samples) => {
                    let bytes = samples_to_pcm_bytes(&samples);
                    if sink.send(Message::Binary(bytes.into())).await.is_err() {
                        break Outcome::ClientGone;
                    }
                }
                // The engine closed the caller's audio; the call end follows separately.
                Err(_) => inbound_open = false,
            },
            msg = stream.next() => match msg {
                Some(Ok(Message::Binary(pcm))) => media.push_outgoing(&pcm),
                Some(Ok(Message::Text(text))) => handle_control(media, text.as_str()),
                Some(Ok(Message::Close(_))) | None => break Outcome::ClientGone,
                Some(Ok(_)) => {}
                Some(Err(err)) => {
                    debug!(error = %err, "call audio socket error");
                    break Outcome::ClientGone;
                }
            },
        }
    };

    match outcome {
        Outcome::Ended(reason) => {
            let notice = serde_json::json!({ "type": "ended", "reason": reason.as_str() });
            let _ = sink.send(Message::Text(notice.to_string().into())).await;
            let _ = sink
                .send(Message::Close(Some(CloseFrame {
                    code: CLOSE_NORMAL,
                    reason: "call ended".into(),
                })))
                .await;
        }
        Outcome::Replaced => {
            let _ = sink
                .send(Message::Close(Some(CloseFrame {
                    code: CLOSE_REPLACED,
                    reason: "replaced by a newer connection".into(),
                })))
                .await;
        }
        Outcome::ClientGone => {}
    }
}

async fn wait_ended(ended: &mut watch::Receiver<Option<CallEndReason>>) -> CallEndReason {
    match ended.wait_for(Option::is_some).await {
        Ok(guard) => (*guard).unwrap_or(CallEndReason::Error),
        Err(_) => CallEndReason::Error,
    }
}

fn handle_control(media: &crate::core::calls::CallMedia, text: &str) {
    match serde_json::from_str::<ControlMessage>(text) {
        Ok(msg) if msg.kind == "clear" => media.clear_outgoing(),
        Ok(msg) => debug!(kind = %msg.kind, "ignoring unknown call audio control message"),
        Err(err) => warn!(error = %err, "ignoring malformed call audio control message"),
    }
}
