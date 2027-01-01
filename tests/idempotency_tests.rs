use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use base64::Engine as _;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::sync::{Notify, watch};
use tower::ServiceExt;

use softagon_relay::api::{AppState, build_router};
use softagon_relay::config::{
    AppConfig, JournalMode, McpConfig, MediaBackendConfig, MediaConfig, SqliteConfig,
    TranscriptionConfig, WebhookConfig, WhisperModel,
};
use softagon_relay::core::events::EventBus;
use softagon_relay::core::queue::TranscriptionQueue;
use softagon_relay::core::service::RelayService;
use softagon_relay::core::sessions::SessionManager;
use softagon_relay::core::webhooks::{WebhookDispatcher, WebhookService};
use softagon_relay::engines::whatsapp::mock::MockWhatsAppEngine;
use softagon_relay::engines::whatsapp::{EngineError, MediaKind};
use softagon_relay::storage::database::Database;
use softagon_relay::storage::media::{MediaStorage, ObjectStoreMediaStorage};
use softagon_relay::transcription::whisper::MockTranscriptionEngine;

struct TestHarness {
    _dir: TempDir,
    service: RelayService,
    db: Database,
    router: Router,
    engine: Arc<MockWhatsAppEngine>,
    api_key: String,
    shutdown_tx: watch::Sender<bool>,
}

impl TestHarness {
    async fn new(docs_public: bool) -> Self {
        let dir = TempDir::new().expect("tempdir");
        let root = dir.path().to_path_buf();
        let api_key = "test-secret-api-key-12345".to_string();

        let config = AppConfig {
            app_host: "127.0.0.1".to_string(),
            app_port: 0,
            api_key: api_key.clone(),
            data_dir: root.clone(),
            tmp_dir: root.join("tmp"),
            docs_enabled: true,
            docs_public,
            media_max_upload_bytes: 5 * 1024 * 1024,
            media_retention_days: 0,
            session_rate_limit_per_minute: 60,
            whatsapp_announce_online: true,
            calls_enabled: false,
            sqlite: SqliteConfig {
                relay_database_path: root.join("relay.db"),
                whatsapp_database_path: root.join("whatsapp-sessions.db"),
                busy_timeout_ms: 5000,
                journal_mode: JournalMode::Wal,
            },
            media: MediaConfig {
                backend: MediaBackendConfig::Local {
                    path: root.join("media"),
                },
            },
            transcription: TranscriptionConfig {
                enabled: true,
                engine: "whisper".to_string(),
                model: WhisperModel::Base,
                language: None,
                model_dir: root.join("models"),
                preload: false,
                idle_unload_seconds: 180,
                threads: 1,
                workers: 1,
                max_queue: 10,
                timeout_seconds: 30,
                delete_temp_audio: true,
                inline_wait_seconds: 0,
            },
            webhooks: WebhookConfig {
                delivery_timeout_seconds: 5,
                max_attempts: 3,
                backoff_base_seconds: 1,
                coalesce_seconds: 0,
            },
            mcp: McpConfig::default(),
        };
        config.ensure_directories().expect("dirs");

        let db = Database::connect(&config.sqlite).await.expect("db");
        let media: Arc<dyn MediaStorage> =
            Arc::new(ObjectStoreMediaStorage::from_config(&config.media).expect("media"));
        let engine = Arc::new(MockWhatsAppEngine::new());
        let tx_engine = Arc::new(MockTranscriptionEngine::new("hello world", "en"));

        let wh_notify = Arc::new(Notify::new());
        let tx_notify = Arc::new(Notify::new());

        let event_bus = EventBus::new(db.clone(), wh_notify.clone(), config.webhooks.max_attempts);
        let tx_queue =
            TranscriptionQueue::new(db.clone(), config.transcription.max_queue, tx_notify);

        let (sessions, event_rx) = SessionManager::new(
            db.clone(),
            media.clone(),
            engine.clone(),
            event_bus,
            tx_queue,
            config.clone(),
        );

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let _event_loop = sessions
            .clone()
            .spawn_event_loop(event_rx, shutdown_rx.clone());
        let _dispatcher = WebhookDispatcher::new(db.clone(), wh_notify, config.webhooks.clone())
            .spawn(shutdown_rx);

        let service = RelayService::new(
            config.clone(),
            db.clone(),
            media.clone(),
            sessions.clone(),
            WebhookService::new(db.clone()),
            tx_engine.clone(),
        );

        let state = AppState {
            config,
            db: db.clone(),
            media,
            sessions,
            webhooks: WebhookService::new(db.clone()),
            transcription_engine: tx_engine,
            pairing_links: softagon_relay::core::pairing::PairingLinkStore::with_database(
                db.clone(),
            ),
        };

        Self {
            _dir: dir,
            service,
            db,
            router: build_router(state),
            engine,
            api_key,
            shutdown_tx,
        }
    }

    async fn request(&self, req: Request<Body>) -> (StatusCode, Value) {
        let resp = self.router.clone().oneshot(req).await.expect("oneshot");
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .expect("body");
        let val = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).to_string()))
        };
        (status, val)
    }

    fn auth_header(&self) -> String {
        format!("Bearer {}", self.api_key)
    }
}

impl Drop for TestHarness {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

const N: usize = 20;

/// A harness with one connected session and an engine that takes a while to send.
async fn connected() -> (Arc<TestHarness>, String) {
    let app = Arc::new(TestHarness::new(false).await);
    let (status, sess) = app
        .request(
            Request::builder()
                .method("POST")
                .uri("/v1/sessions")
                .header(header::AUTHORIZATION, app.auth_header())
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "name": "primary" }).to_string()))
                .unwrap(),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED);
    let id = sess["id"].as_str().unwrap().to_string();
    app.engine
        .simulate_connected(&id, "15550000001", "15550000001@s.whatsapp.net")
        .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    app.engine.set_send_delay(Duration::from_millis(300));
    (app, id)
}

async fn post(
    app: &TestHarness,
    session: &str,
    route: &str,
    key: &str,
    body: &Value,
) -> (StatusCode, Value) {
    app.request(
        Request::builder()
            .method("POST")
            .uri(format!("/v1/sessions/{session}/messages/{route}"))
            .header(header::AUTHORIZATION, app.auth_header())
            .header(header::CONTENT_TYPE, "application/json")
            .header("Idempotency-Key", key)
            .body(Body::from(body.to_string()))
            .unwrap(),
    )
    .await
}

fn text(body: &str) -> Value {
    json!({ "to": "15550000002", "text": body })
}

fn image() -> Value {
    let b64 = base64::engine::general_purpose::STANDARD.encode(b"fake-image-bytes");
    json!({ "to": "15550000002", "media_type": "image", "mime_type": "image/png", "data_base64": b64 })
}

async fn burst(
    app: &Arc<TestHarness>,
    session: &str,
    route: &'static str,
    body: Value,
) -> Vec<(StatusCode, Value)> {
    let calls: Vec<_> = (0..N)
        .map(|_| {
            let (app, session, body) = (app.clone(), session.to_string(), body.clone());
            tokio::spawn(async move { post(&app, &session, route, "burst-1", &body).await })
        })
        .collect();
    let mut answers = Vec::new();
    for call in calls {
        answers.push(call.await.unwrap());
    }
    answers
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_texts_with_one_key_send_once() {
    let (app, session) = connected().await;
    let answers = burst(&app, &session, "text", text("hello")).await;
    assert_eq!(app.engine.sent_texts.read().await.len(), 1);
    for (status, body) in &answers {
        assert_eq!(*status, StatusCode::CREATED);
        assert_eq!(body, &answers[0].1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_media_with_one_key_send_once() {
    let (app, session) = connected().await;
    let answers = burst(&app, &session, "media", image()).await;
    assert_eq!(app.engine.sent_media.read().await.len(), 1);
    for (status, body) in &answers {
        assert_eq!(*status, StatusCode::CREATED);
        assert_eq!(body, &answers[0].1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_service_sends_with_one_key_send_once() {
    let (app, session) = connected().await;
    let b64 = base64::engine::general_purpose::STANDARD.encode(b"fake-image-bytes");
    let mut calls = Vec::new();
    for _ in 0..N {
        let (app2, session2) = (app.clone(), session.clone());
        calls.push(tokio::spawn(async move {
            app2.service
                .send_text_message(&session2, "15550000002", "hello", Some("svc-text"))
                .await
                .map(|m| m.id)
        }));
        let (app2, session2, b64) = (app.clone(), session.clone(), b64.clone());
        calls.push(tokio::spawn(async move {
            app2.service
                .send_media_message(
                    &session2,
                    "15550000002",
                    MediaKind::Image,
                    Some("image/png"),
                    None,
                    None,
                    Some(&b64),
                    None,
                    Some("svc-media"),
                )
                .await
                .map(|m| m.id)
        }));
    }
    for call in calls {
        call.await.unwrap().expect("send");
    }
    assert_eq!(app.engine.sent_texts.read().await.len(), 1);
    assert_eq!(app.engine.sent_media.read().await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn another_payload_while_in_flight_is_not_told_it_was_sent() {
    let (app, session) = connected().await;
    let first = {
        let (app, session) = (app.clone(), session.clone());
        tokio::spawn(async move { post(&app, &session, "text", "k", &text("one")).await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (status, _) = post(&app, &session, "text", "k", &text("two")).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(first.await.unwrap().0, StatusCode::CREATED);
    assert_eq!(app.engine.sent_texts.read().await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_certain_failure_frees_the_key() {
    let (app, session) = connected().await;
    app.engine
        .fail_next_send(EngineError::NotConnected("x".into()));
    let (status, _) = post(&app, &session, "text", "k", &text("hello")).await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _) = post(&app, &session, "text", "k", &text("hello")).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(app.engine.sent_texts.read().await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failure_of_unknown_outcome_is_not_sent_again() {
    let (app, session) = connected().await;
    app.engine
        .fail_next_send(EngineError::Protocol("ack timed out".into()));
    let answers = burst(&app, &session, "text", text("hello")).await;
    let (status, _) = post(&app, &session, "text", "burst-1", &text("hello")).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    for (status, _) in &answers {
        assert_eq!(*status, StatusCode::SERVICE_UNAVAILABLE);
    }
    assert_eq!(app.engine.sent_texts.read().await.len(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_that_gives_up_does_not_cancel_or_repeat_the_send() {
    let (app, session) = connected().await;
    let gave_up = tokio::time::timeout(
        Duration::from_millis(100),
        post(&app, &session, "text", "k", &text("hello")),
    )
    .await;
    assert!(gave_up.is_err());
    let (status, _) = post(&app, &session, "text", "k", &text("hello")).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(app.engine.sent_texts.read().await.len(), 1);
}

/// What a process that died between reserving and recording leaves behind.
async fn abandon(app: &TestHarness, session: &str, key: &str, age: Duration) {
    // Send once to learn the request hash, then turn the record back into a reservation.
    post(app, session, "text", key, &text("hello")).await;
    let at = (chrono::Utc::now() - chrono::Duration::from_std(age).unwrap())
        .to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
    sqlx::query(
        "UPDATE idempotency_keys SET response_status = 504, response_body = '', created_at = ?1 \
         WHERE key = ?2 AND session_id = ?3",
    )
    .bind(at)
    .bind(key)
    .bind(session)
    .execute(app.db.pool())
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_abandoned_reservation_is_not_sent_again_right_away() {
    let (app, session) = connected().await;
    abandon(&app, &session, "k", Duration::from_secs(60)).await;
    let started = std::time::Instant::now();
    let (status, _) = post(&app, &session, "text", "k", &text("hello")).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(app.engine.sent_texts.read().await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_expired_reservation_is_taken_over_by_one_caller() {
    let (app, session) = connected().await;
    abandon(&app, &session, "burst-1", Duration::from_secs(11 * 60)).await;
    let answers = burst(&app, &session, "text", text("hello")).await;
    assert!(answers.iter().all(|(s, _)| *s == StatusCode::CREATED));
    assert_eq!(app.engine.sent_texts.read().await.len(), 2);
}

fn quoted(body: &str) -> Value {
    json!({ "to": "15550000002", "text": body, "reply_to_message_id": "Q1" })
}

/// Ages the key's record past the time an unfinished one holds it.
async fn backdate(app: &TestHarness, key: &str) {
    let at = (chrono::Utc::now() - chrono::Duration::minutes(11))
        .to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
    let done = sqlx::query("UPDATE idempotency_keys SET created_at = ?1 WHERE key = ?2")
        .bind(at)
        .bind(key)
        .execute(app.db.pool())
        .await
        .unwrap();
    assert_eq!(done.rows_affected(), 1);
}

// A 409 means "this key's message went". A caller that drops the quote and repeats a send of
// unknown outcome must not be told that.
#[tokio::test(flavor = "multi_thread")]
async fn without_the_quote_after_an_unknown_outcome_is_unknown_too() {
    let (app, session) = connected().await;
    app.engine
        .fail_next_send(EngineError::Protocol("ack timed out".into()));
    let (status, _) = post(&app, &session, "text", "k", &quoted("hello")).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let (status, _) = post(&app, &session, "text", "k", &text("hello")).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(app.engine.sent_texts.read().await.len(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn without_the_quote_while_in_flight_is_unknown_and_after_it_went_a_conflict() {
    let (app, session) = connected().await;
    let first = {
        let (app, session) = (app.clone(), session.clone());
        tokio::spawn(async move { post(&app, &session, "text", "k", &quoted("hello")).await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (status, _) = post(&app, &session, "text", "k", &text("hello")).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(first.await.unwrap().0, StatusCode::CREATED);
    let (status, _) = post(&app, &session, "text", "k", &text("hello")).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(app.engine.sent_texts.read().await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_expired_unknown_outcome_lets_another_payload_send_once() {
    let (app, session) = connected().await;
    app.engine
        .fail_next_send(EngineError::Protocol("ack timed out".into()));
    post(&app, &session, "text", "burst-1", &quoted("hello")).await;
    backdate(&app, "burst-1").await;
    let answers = burst(&app, &session, "text", text("hello")).await;
    assert!(answers.iter().all(|(s, _)| *s == StatusCode::CREATED));
    assert_eq!(app.engine.sent_texts.read().await.len(), 1);
    let (status, _) = post(&app, &session, "text", "burst-1", &quoted("hello")).await;
    assert_eq!(status, StatusCode::CONFLICT);
}

/// Starts a slow send under key `k` and ages its record while it is still running.
async fn slow_send_past_the_ttl(
    app: &Arc<TestHarness>,
    session: &str,
) -> tokio::task::JoinHandle<(StatusCode, Value)> {
    app.engine.set_send_delay(Duration::from_millis(1500));
    let first = {
        let (app, session) = (app.clone(), session.to_string());
        tokio::spawn(async move { post(&app, &session, "text", "k", &text("hello")).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    backdate(app, "k").await;
    app.engine.set_send_delay(Duration::ZERO);
    first
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_send_is_never_taken_over() {
    let (app, session) = connected().await;
    let first = slow_send_past_the_ttl(&app, &session).await;
    let second = post(&app, &session, "text", "k", &text("hello")).await;
    let first = first.await.unwrap();
    assert_eq!(first.0, StatusCode::CREATED);
    assert_eq!(second, first);
    assert_eq!(app.engine.sent_texts.read().await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn another_payload_cannot_take_over_a_live_send() {
    let (app, session) = connected().await;
    let first = slow_send_past_the_ttl(&app, &session).await;
    let (status, _) = post(&app, &session, "text", "k", &text("other")).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(first.await.unwrap().0, StatusCode::CREATED);
    assert_eq!(app.engine.sent_texts.read().await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_request_cannot_free_a_live_send_for_a_third() {
    let (app, session) = connected().await;
    let first = slow_send_past_the_ttl(&app, &session).await;
    // Would fail the second request's own send, if it made one.
    app.engine
        .fail_next_send(EngineError::NotConnected("x".into()));
    let second = post(&app, &session, "text", "k", &text("hello")).await;
    let third = post(&app, &session, "text", "k", &text("hello")).await;
    assert_eq!(first.await.unwrap().0, StatusCode::CREATED);
    assert_eq!(second.0, StatusCode::CREATED);
    assert_eq!(third.0, StatusCode::CREATED);
    assert_eq!(app.engine.sent_texts.read().await.len(), 1);
}

/// A send whose record was taken over (by another process) must not write on the new one.
#[tokio::test(flavor = "multi_thread")]
async fn an_outcome_is_recorded_on_its_own_reservation_only() {
    let app = TestHarness::new(false).await;
    let later = chrono::Utc::now() + chrono::Duration::hours(1);
    let reserve = || app.db.reserve_idempotency_key("k", "s", "h", later);
    let first = reserve().await.unwrap().unwrap();
    let second = reserve().await.unwrap().unwrap();
    app.db
        .complete_idempotency_key("k", "s", &first, "{}")
        .await
        .unwrap();
    app.db
        .mark_idempotency_key_unknown("k", "s", &first)
        .await
        .unwrap();
    app.db
        .release_idempotency_key("k", "s", &first)
        .await
        .unwrap();
    let record = app.db.get_idempotency_key("k", "s").await.unwrap().unwrap();
    assert_eq!(record.response_status, 504);
    assert_eq!(record.response_body, second);
}

fn file(bytes: &[u8], caption: &str) -> Value {
    let b64 = base64::engine::general_purpose::STANDARD.encode(bytes);
    json!({ "to": "15550000002", "media_type": "document", "mime_type": "application/pdf",
        "filename": "a.pdf", "caption": caption, "data_base64": b64 })
}

#[tokio::test(flavor = "multi_thread")]
async fn another_file_or_caption_under_a_used_key_is_refused() {
    let (app, session) = connected().await;
    let (status, sent) = post(&app, &session, "media", "k", &file(b"one", "hi")).await;
    assert_eq!(status, StatusCode::CREATED);
    let mut renamed = file(b"one", "hi");
    renamed["filename"] = json!("b.pdf");
    for other in [file(b"two", "hi"), file(b"one", "yo"), renamed] {
        let (status, body) = post(&app, &session, "media", "k", &other).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert!(body.to_string().contains("different request payload"));
    }
    let (status, again) = post(&app, &session, "media", "k", &file(b"one", "hi")).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(again, sent);
    assert_eq!(app.engine.sent_media.read().await.len(), 1);
}

// A record kept by an earlier version knows only the file's length: it still counts as sent.
#[tokio::test(flavor = "multi_thread")]
async fn a_media_record_from_an_earlier_version_is_not_sent_again() {
    use sha2::{Digest, Sha256};
    let (app, session) = connected().await;
    let body = file(b"one", "hi");
    let (_, sent) = post(&app, &session, "media", "k", &body).await;
    let len = body["data_base64"].as_str().unwrap().len();
    let old = format!("media:15550000002:document:application/pdf:b64:{len}:false:");
    sqlx::query("UPDATE idempotency_keys SET request_hash = ?1 WHERE key = 'k'")
        .bind(hex::encode(Sha256::digest(old.as_bytes())))
        .execute(app.db.pool())
        .await
        .unwrap();
    let (status, again) = post(&app, &session, "media", "k", &body).await;
    assert_eq!(status, StatusCode::CREATED, "{again}");
    assert_eq!(again, sent);
    assert_eq!(app.engine.sent_media.read().await.len(), 1);
}

// The same, for the path the MCP tool takes, whose earlier record left the type out.
#[tokio::test(flavor = "multi_thread")]
async fn a_service_media_record_from_an_earlier_version_is_not_sent_again() {
    use sha2::{Digest, Sha256};
    let (app, session) = connected().await;
    let b64 = base64::engine::general_purpose::STANDARD.encode(b"one");
    let send = || {
        app.service.send_media_message(
            &session,
            "15550000002",
            MediaKind::Document,
            Some("application/pdf"),
            None,
            None,
            Some(&b64),
            None,
            Some("k"),
        )
    };
    let sent = send().await.expect("send");
    let old = format!("media:15550000002:document:b64:{}:false:", b64.len());
    sqlx::query("UPDATE idempotency_keys SET request_hash = ?1 WHERE key = 'k'")
        .bind(hex::encode(Sha256::digest(old.as_bytes())))
        .execute(app.db.pool())
        .await
        .unwrap();
    assert_eq!(send().await.expect("again").id, sent.id);
    assert_eq!(app.engine.sent_media.read().await.len(), 1);
}
