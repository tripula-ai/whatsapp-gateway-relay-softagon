use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Serialize;

use crate::core::calls::CallError;
use crate::core::queue::QueueError;
use crate::core::sessions::SessionError;
use crate::core::webhooks::WebhookError;
use crate::engines::whatsapp::EngineError;
use crate::storage::database::DbError;

#[derive(Debug, Serialize)]
pub struct ErrorBody {
    pub error: &'static str,
    pub message: String,
}

#[derive(Debug)]
pub enum ApiError {
    BadRequest(String),
    Unauthorized(String),
    NotFound(String),
    Conflict(String),
    Unprocessable(String),
    TooManyRequests(String),
    ServiceUnavailable(String),
    BadGateway(String),
    Internal(String),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, code, message) = match self {
            Self::BadRequest(m) => (StatusCode::BAD_REQUEST, "bad_request", m),
            Self::Unauthorized(m) => (StatusCode::UNAUTHORIZED, "unauthorized", m),
            Self::NotFound(m) => (StatusCode::NOT_FOUND, "not_found", m),
            Self::Conflict(m) => (StatusCode::CONFLICT, "conflict", m),
            Self::Unprocessable(m) => (StatusCode::UNPROCESSABLE_ENTITY, "unprocessable", m),
            Self::TooManyRequests(m) => (StatusCode::TOO_MANY_REQUESTS, "too_many_requests", m),
            Self::ServiceUnavailable(m) => {
                (StatusCode::SERVICE_UNAVAILABLE, "service_unavailable", m)
            }
            Self::BadGateway(m) => (StatusCode::BAD_GATEWAY, "engine_error", m),
            Self::Internal(m) => (StatusCode::INTERNAL_SERVER_ERROR, "internal_error", m),
        };
        (
            status,
            Json(ErrorBody {
                error: code,
                message,
            }),
        )
            .into_response()
    }
}

impl From<DbError> for ApiError {
    fn from(value: DbError) -> Self {
        Self::Internal(value.to_string())
    }
}

impl From<WebhookError> for ApiError {
    fn from(value: WebhookError) -> Self {
        match value {
            WebhookError::InvalidUrl(m)
            | WebhookError::InvalidEventType(m)
            | WebhookError::InvalidAuthHeader(m) => Self::BadRequest(m),
            WebhookError::NotFound(m) => Self::NotFound(m),
            WebhookError::Db(e) => Self::Internal(e.to_string()),
        }
    }
}

impl From<SessionError> for ApiError {
    fn from(value: SessionError) -> Self {
        match value {
            SessionError::NotFound(m) | SessionError::MessageNotFound(m) => Self::NotFound(m),
            SessionError::RateLimited(m) => Self::TooManyRequests(m),
            SessionError::BadRequest(m) => Self::BadRequest(m),
            SessionError::Conflict(m) => Self::Conflict(m),
            SessionError::Unsure(m) => Self::ServiceUnavailable(m),
            SessionError::Queue(QueueError::QueueFull(max)) => {
                Self::TooManyRequests(format!("transcription queue is full (max {max})"))
            }
            SessionError::Queue(QueueError::Db(e)) => Self::Internal(e.to_string()),
            SessionError::Engine(EngineError::SessionNotFound(m)) => Self::NotFound(m),
            SessionError::Engine(EngineError::NotConnected(m)) => {
                Self::Conflict(format!("session is not connected: {m}"))
            }
            SessionError::Engine(EngineError::InvalidRecipient(m)) => Self::BadRequest(m),
            SessionError::Engine(e) => Self::ServiceUnavailable(e.to_string()),
            SessionError::Db(e) => Self::Internal(e.to_string()),
            SessionError::Media(e) => Self::Internal(e.to_string()),
        }
    }
}

impl From<CallError> for ApiError {
    fn from(value: CallError) -> Self {
        match value {
            CallError::Disabled => Self::NotFound(value.to_string()),
            CallError::NotFound(m) => Self::NotFound(format!("call not found: {m}")),
            CallError::Conflict(m) => Self::Conflict(m),
            CallError::InvalidNumber(_) => Self::BadRequest(value.to_string()),
            CallError::Engine(e) => SessionError::Engine(e).into(),
        }
    }
}

impl ApiError {
    /// Status codes of `POST /v1/sessions/{id}/calls` (placing a call): 400 bad number,
    /// 404 unknown session, 409 a call already on the session, 422 calls disabled or the
    /// number is not on WhatsApp, 502 anything the engine failed at.
    pub fn from_place_call(value: CallError) -> Self {
        match value {
            CallError::Disabled => Self::Unprocessable(value.to_string()),
            CallError::InvalidNumber(_) => Self::BadRequest(value.to_string()),
            CallError::NotFound(m) => Self::NotFound(m),
            CallError::Conflict(m) => Self::Conflict(m),
            CallError::Engine(EngineError::NotOnWhatsApp(m)) => {
                Self::Unprocessable(format!("not on WhatsApp: {m}"))
            }
            CallError::Engine(EngineError::InvalidRecipient(m)) => Self::BadRequest(m),
            CallError::Engine(EngineError::SessionNotFound(m)) => Self::NotFound(m),
            // Engine messages may carry a JID: answer with a fixed text per kind.
            CallError::Engine(EngineError::NotConnected(_)) => {
                Self::BadGateway("the session is not connected to WhatsApp".into())
            }
            CallError::Engine(e) => Self::BadGateway(format!(
                "could not place the call ({}); the callee may still be ringing, do not retry automatically",
                e.kind()
            )),
        }
    }
}
