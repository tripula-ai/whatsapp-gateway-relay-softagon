use axum::extract::{Request, State};
use axum::http::header;
use axum::middleware::Next;
use axum::response::Response;
use subtle::ConstantTimeEq;

use crate::api::AppState;
use crate::api::error::ApiError;

fn key_matches(expected: &str, provided: &str) -> bool {
    let expected = expected.as_bytes();
    let provided = provided.trim().as_bytes();
    expected.len() == provided.len() && bool::from(expected.ct_eq(provided))
}

/// The `key` query parameter, for WebSocket clients that cannot set headers.
fn query_key(req: &Request) -> Option<String> {
    let query = req.uri().query()?;
    url::form_urlencoded::parse(query.as_bytes())
        .find(|(name, _)| name == "key")
        .map(|(_, value)| value.into_owned())
}

/// Bearer auth, or `?key=<RELAY_API_KEY>` when no Authorization header is sent.
/// Used only by the call audio WebSocket.
pub async fn require_bearer_or_query_key(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Result<Response, ApiError> {
    if req.headers().contains_key(header::AUTHORIZATION) {
        return require_bearer_auth(State(state), req, next).await;
    }
    match query_key(&req) {
        Some(key) if key_matches(&state.config.api_key, &key) => Ok(next.run(req).await),
        Some(_) => Err(ApiError::Unauthorized("invalid API key".into())),
        None => Err(ApiError::Unauthorized(
            "missing Authorization Bearer token or key query parameter".into(),
        )),
    }
}

pub async fn require_bearer_auth(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let Some(auth_header) = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return Err(ApiError::Unauthorized(
            "missing Authorization Bearer token".into(),
        ));
    };

    let Some(token) = auth_header.strip_prefix("Bearer ") else {
        return Err(ApiError::Unauthorized(
            "Authorization header must use Bearer scheme".into(),
        ));
    };

    if !key_matches(&state.config.api_key, token) {
        return Err(ApiError::Unauthorized("invalid API key".into()));
    }

    Ok(next.run(req).await)
}
