//! Incoming voice calls against the mock engine: webhooks, REST routes and the audio WebSocket.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::http::StatusCode;
use axum::routing::post;
use chrono::Utc;
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify, watch};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

use softagon_relay::api::{AppState, build_router};
use softagon_relay::config::{
    AppConfig, JournalMode, McpConfig, MediaBackendConfig, MediaConfig, SqliteConfig,
    TranscriptionConfig, WebhookConfig, WhisperModel,
};
use softagon_relay::core::calls::CallManager;
use softagon_relay::core::calls::audio::FRAME_SAMPLES;
use softagon_relay::core::events::EventBus;
use softagon_relay::core::queue::TranscriptionQueue;
use softagon_relay::core::sessions::SessionManager;
use softagon_relay::core::webhooks::{WebhookDispatcher, WebhookService};
use softagon_relay::engines::whatsapp::mock::{MockCallState, MockWhatsAppEngine};
use softagon_relay::engines::whatsapp::{CallEndReason, IncomingCallInfo, WhatsAppEngine};
use softagon_relay::storage::database::Database;
use softagon_relay::storage::media::{MediaStorage, ObjectStoreMediaStorage};
use softagon_relay::transcription::whisper::MockTranscriptionEngine;

const API_KEY: &str = "test-secret-api-key-12345";

fn test_config(root: &std::path::Path, calls_enabled: bool) -> AppConfig {
    AppConfig {
        app_host: "127.0.0.1".to_string(),
        app_port: 0,
        api_key: API_KEY.to_string(),
        data_dir: root.to_path_buf(),
        tmp_dir: root.join("tmp"),
        docs_enabled: false,
        docs_public: false,
        media_max_upload_bytes: 5 * 1024 * 1024,
        media_retention_days: 0,
        session_rate_limit_per_minute: 60,
        whatsapp_announce_online: true,
        calls_enabled,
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
            enabled: false,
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
    }
}

type Hooks = Arc<Mutex<Vec<Value>>>;

struct Relay {
    _dir: TempDir,
    addr: SocketAddr,
    engine: Arc<MockWhatsAppEngine>,
    http: reqwest::Client,
    hooks: Hooks,
    session_id: String,
    shutdown_tx: watch::Sender<bool>,
}

impl Drop for Relay {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

async fn spawn_hook_receiver() -> (Hooks, SocketAddr) {
    let hooks: Hooks = Arc::new(Mutex::new(Vec::new()));
    let store = hooks.clone();
    let app = Router::new().route(
        "/hook",
        post(move |body: Bytes| {
            let store = store.clone();
            async move {
                if let Ok(v) = serde_json::from_slice::<Value>(&body) {
                    store.lock().await.push(v);
                }
                StatusCode::OK
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (hooks, addr)
}

impl Relay {
    async fn start(calls_enabled: bool) -> Self {
        let dir = TempDir::new().unwrap();
        let config = test_config(dir.path(), calls_enabled);
        config.ensure_directories().unwrap();
        let db = Database::connect(&config.sqlite).await.unwrap();
        let media: Arc<dyn MediaStorage> =
            Arc::new(ObjectStoreMediaStorage::from_config(&config.media).unwrap());
        let engine = Arc::new(MockWhatsAppEngine::new());
        let wh_notify = Arc::new(Notify::new());
        let events = EventBus::new(db.clone(), wh_notify.clone(), 3);
        let queue = TranscriptionQueue::new(db.clone(), 10, Arc::new(Notify::new()));
        let (sessions, event_rx) = SessionManager::new(
            db.clone(),
            media.clone(),
            engine.clone(),
            events,
            queue,
            config.clone(),
        );
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        sessions
            .clone()
            .spawn_event_loop(event_rx, shutdown_rx.clone());
        WebhookDispatcher::new(db.clone(), wh_notify, config.webhooks.clone()).spawn(shutdown_rx);

        let webhooks = WebhookService::new(db.clone());
        let (hooks, hook_addr) = spawn_hook_receiver().await;
        webhooks
            .create(
                &format!("http://{hook_addr}/hook"),
                None,
                None,
                None,
                None,
                vec!["call.incoming".into(), "call.ended".into()],
                true,
                None,
            )
            .await
            .unwrap();

        let session = sessions.create_session("primary", None).await.unwrap();
        engine
            .simulate_connected(&session.id, "5511999999999", "5511999999999@s.whatsapp.net")
            .await;

        let state = AppState {
            config,
            db: db.clone(),
            media,
            sessions,
            webhooks,
            transcription_engine: Arc::new(MockTranscriptionEngine::new("hi", "en")),
            pairing_links: softagon_relay::core::pairing::PairingLinkStore::with_database(db),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = build_router(state);
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        Self {
            _dir: dir,
            addr,
            engine,
            http: reqwest::Client::new(),
            hooks,
            session_id: session.id,
            shutdown_tx,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }

    fn calls_path(&self, call_id: &str, action: &str) -> String {
        format!("/v1/sessions/{}/calls/{call_id}/{action}", self.session_id)
    }

    async fn post(&self, path: &str) -> (StatusCode, Value) {
        let resp = self
            .http
            .post(self.url(path))
            .bearer_auth(API_KEY)
            .send()
            .await
            .unwrap();
        let status = StatusCode::from_u16(resp.status().as_u16()).unwrap();
        (status, resp.json().await.unwrap_or(Value::Null))
    }

    async fn get(&self, path: &str) -> (StatusCode, Value) {
        let resp = self
            .http
            .get(self.url(path))
            .bearer_auth(API_KEY)
            .send()
            .await
            .unwrap();
        let status = StatusCode::from_u16(resp.status().as_u16()).unwrap();
        (status, resp.json().await.unwrap_or(Value::Null))
    }

    async fn ring(&self, call_id: &str) {
        self.engine
            .simulate_incoming_call(
                &self.session_id,
                IncomingCallInfo {
                    call_id: call_id.to_string(),
                    from: "123456789@lid".to_string(),
                    from_phone: Some("5511988887777".to_string()),
                    from_name: Some("Juliano".to_string()),
                    is_video: false,
                    at: Utc::now(),
                },
            )
            .await;
    }

    async fn wait_hook(&self, event: &str, call_id: &str) -> Value {
        for _ in 0..200 {
            {
                let hooks = self.hooks.lock().await;
                if let Some(hook) = hooks
                    .iter()
                    .find(|h| h["type"] == event && h["data"]["call_id"] == call_id)
                {
                    return hook.clone();
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("no {event} webhook for {call_id}");
    }

    async fn wait_listed(&self, call_id: &str, state: &str) {
        for _ in 0..100 {
            let (_, body) = self
                .get(&format!("/v1/sessions/{}/calls", self.session_id))
                .await;
            let found = body["calls"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["call_id"] == call_id && c["state"] == state);
            if found {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("call {call_id} never listed as {state}");
    }

    fn ws_url(&self, call_id: &str, key: Option<&str>) -> String {
        let base = format!("ws://{}{}", self.addr, self.calls_path(call_id, "audio"));
        match key {
            Some(k) => format!("{base}?key={k}"),
            None => base,
        }
    }

    async fn connect_audio(
        &self,
        call_id: &str,
    ) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>
    {
        let mut req = self.ws_url(call_id, None).into_client_request().unwrap();
        req.headers_mut().insert(
            "Authorization",
            format!("Bearer {API_KEY}").parse().unwrap(),
        );
        let (ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
        ws
    }
}

fn pcm(value: i16, samples: usize) -> Vec<u8> {
    std::iter::repeat_n(value, samples)
        .flat_map(|s| s.to_le_bytes())
        .collect()
}

async fn next_frame(rx: &async_channel::Receiver<Vec<i16>>) -> Vec<i16> {
    tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("frame in time")
        .expect("pacer open")
}

#[tokio::test]
async fn calls_are_ignored_when_disabled() {
    let relay = Relay::start(false).await;
    relay.ring("CALL-OFF").await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let (status, body) = relay
        .get(&format!("/v1/sessions/{}/calls", relay.session_id))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["enabled"], false);
    assert_eq!(body["calls"].as_array().unwrap().len(), 0);

    let (status, _) = relay.post(&relay.calls_path("CALL-OFF", "accept")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    // The phone keeps ringing: the relay neither answered nor declined.
    assert_eq!(
        relay.engine.call_state(&relay.session_id, "CALL-OFF").await,
        Some(MockCallState::Ringing)
    );
    assert!(relay.hooks.lock().await.is_empty());
}

#[tokio::test]
async fn incoming_call_is_answered_streams_audio_both_ways_and_ends() {
    let relay = Relay::start(true).await;
    relay.ring("CALL-1").await;

    let hook = relay.wait_hook("call.incoming", "CALL-1").await;
    let data = &hook["data"];
    assert_eq!(data["session_id"], relay.session_id.as_str());
    assert_eq!(data["from"], "123456789@lid");
    assert_eq!(data["from_phone"], "5511988887777");
    assert_eq!(data["from_name"], "Juliano");
    assert_eq!(data["is_video"], false);
    assert!(data["at"].is_string());
    relay.wait_listed("CALL-1", "ringing").await;

    let (status, body) = relay.post(&relay.calls_path("CALL-1", "accept")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["call_id"], "CALL-1");
    assert_eq!(
        body["audio_ws"],
        format!("/v1/sessions/{}/calls/CALL-1/audio", relay.session_id)
    );
    let (status, _) = relay.post(&relay.calls_path("CALL-1", "accept")).await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _) = relay.post(&relay.calls_path("CALL-1", "reject")).await;
    assert_eq!(status, StatusCode::CONFLICT);
    relay.wait_listed("CALL-1", "active").await;

    let audio = relay
        .engine
        .call_audio(&relay.session_id, "CALL-1")
        .await
        .expect("engine got audio ports");

    // Before any agent audio the caller hears silence, one full frame at a time.
    let frame = next_frame(&audio.to_caller).await;
    assert_eq!(frame.len(), FRAME_SAMPLES);
    assert!(frame.iter().all(|s| *s == 0));

    let mut ws = relay.connect_audio("CALL-1").await;

    // Agent audio in odd-sized chunks comes out re-chunked into 60 ms frames.
    let bytes = pcm(1000, FRAME_SAMPLES * 2);
    ws.send(Message::Binary(bytes[..1001].to_vec().into()))
        .await
        .unwrap();
    ws.send(Message::Binary(bytes[1001..].to_vec().into()))
        .await
        .unwrap();
    let mut voiced = 0;
    for _ in 0..20 {
        let frame = next_frame(&audio.to_caller).await;
        assert_eq!(frame.len(), FRAME_SAMPLES);
        if frame.iter().all(|s| *s == 1000) {
            voiced += 1;
            if voiced == 2 {
                break;
            }
        }
    }
    assert_eq!(voiced, 2, "both agent frames reached the caller");

    // The caller's voice reaches the WebSocket as raw s16le.
    audio
        .from_caller
        .send(vec![7; FRAME_SAMPLES])
        .await
        .unwrap();
    let received = loop {
        match tokio::time::timeout(Duration::from_secs(2), ws.next()).await {
            Ok(Some(Ok(Message::Binary(b)))) => break b,
            Ok(Some(Ok(_))) => continue,
            other => panic!("expected caller audio, got {other:?}"),
        }
    };
    assert_eq!(received.len(), FRAME_SAMPLES * 2);
    assert_eq!(&received[..2], &7i16.to_le_bytes());

    // Barge-in: queued agent audio is dropped and silence follows within a few frames.
    ws.send(Message::Binary(pcm(500, 16_000 * 5).into()))
        .await
        .unwrap();
    loop {
        let frame = next_frame(&audio.to_caller).await;
        if frame.iter().all(|s| *s == 500) {
            break;
        }
    }
    ws.send(Message::Text(json!({"type": "clear"}).to_string().into()))
        .await
        .unwrap();
    let mut silent_after_clear = false;
    for _ in 0..10 {
        let frame = next_frame(&audio.to_caller).await;
        if frame.iter().all(|s| *s == 0) {
            silent_after_clear = true;
            break;
        }
    }
    assert!(silent_after_clear, "clear dropped the queued audio");
    for _ in 0..3 {
        assert!(next_frame(&audio.to_caller).await.iter().all(|s| *s == 0));
    }

    let (status, body) = relay.post(&relay.calls_path("CALL-1", "end")).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let mut ended_notice = None;
    while let Ok(Some(msg)) = tokio::time::timeout(Duration::from_secs(2), ws.next()).await {
        match msg {
            Ok(Message::Text(text)) => ended_notice = Some(text.to_string()),
            Ok(Message::Close(_)) | Err(_) => break,
            Ok(_) => {}
        }
    }
    let notice: Value = serde_json::from_str(&ended_notice.expect("ended notice")).unwrap();
    assert_eq!(notice, json!({"type": "ended", "reason": "hangup_local"}));

    let hook = relay.wait_hook("call.ended", "CALL-1").await;
    assert_eq!(hook["data"]["reason"], "hangup_local");
    assert!(hook["data"]["duration_ms"].is_u64());
    assert_eq!(
        relay.engine.call_state(&relay.session_id, "CALL-1").await,
        Some(MockCallState::Ended)
    );
    let (status, _) = relay.post(&relay.calls_path("CALL-1", "end")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn reject_remote_hangup_and_missed_calls_report_their_reason() {
    let relay = Relay::start(true).await;

    relay.ring("CALL-R").await;
    relay.wait_listed("CALL-R", "ringing").await;
    let (status, _) = relay.post(&relay.calls_path("CALL-R", "end")).await;
    assert_eq!(status, StatusCode::CONFLICT, "end is for answered calls");
    let (status, body) = relay.post(&relay.calls_path("CALL-R", "reject")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        relay.engine.call_state(&relay.session_id, "CALL-R").await,
        Some(MockCallState::Rejected)
    );
    let hook = relay.wait_hook("call.ended", "CALL-R").await;
    assert_eq!(hook["data"]["reason"], "rejected");
    assert!(hook["data"].get("duration_ms").is_none());

    relay.ring("CALL-H").await;
    relay.wait_listed("CALL-H", "ringing").await;
    let (status, _) = relay.post(&relay.calls_path("CALL-H", "accept")).await;
    assert_eq!(status, StatusCode::OK);
    let mut ws = relay.connect_audio("CALL-H").await;
    relay
        .engine
        .simulate_call_ended(&relay.session_id, "CALL-H", CallEndReason::HangupRemote)
        .await;
    let hook = relay.wait_hook("call.ended", "CALL-H").await;
    assert_eq!(hook["data"]["reason"], "hangup_remote");
    let mut saw_notice = false;
    while let Ok(Some(Ok(msg))) = tokio::time::timeout(Duration::from_secs(2), ws.next()).await {
        if let Message::Text(text) = msg {
            let v: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(v, json!({"type": "ended", "reason": "hangup_remote"}));
            saw_notice = true;
        }
    }
    assert!(saw_notice);

    relay.ring("CALL-M").await;
    relay.wait_listed("CALL-M", "ringing").await;
    relay
        .engine
        .simulate_call_ended(&relay.session_id, "CALL-M", CallEndReason::Missed)
        .await;
    let hook = relay.wait_hook("call.ended", "CALL-M").await;
    assert_eq!(hook["data"]["reason"], "missed");

    let (_, body) = relay
        .get(&format!("/v1/sessions/{}/calls", relay.session_id))
        .await;
    assert_eq!(body["calls"].as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn audio_socket_auth_and_replacement() {
    let relay = Relay::start(true).await;
    relay.ring("CALL-W").await;
    relay.wait_listed("CALL-W", "ringing").await;

    // Not answered yet: no audio to stream.
    let mut req = relay.ws_url("CALL-W", None).into_client_request().unwrap();
    req.headers_mut().insert(
        "Authorization",
        format!("Bearer {API_KEY}").parse().unwrap(),
    );
    assert!(tokio_tungstenite::connect_async(req).await.is_err());

    let (status, _) = relay.post(&relay.calls_path("CALL-W", "accept")).await;
    assert_eq!(status, StatusCode::OK);

    // No credentials, or a wrong key, are refused.
    assert!(
        tokio_tungstenite::connect_async(relay.ws_url("CALL-W", None))
            .await
            .is_err()
    );
    assert!(
        tokio_tungstenite::connect_async(relay.ws_url("CALL-W", Some("wrong")))
            .await
            .is_err()
    );

    let (mut first, _) = tokio_tungstenite::connect_async(relay.ws_url("CALL-W", Some(API_KEY)))
        .await
        .expect("?key= is accepted");
    relay.wait_listed("CALL-W", "active").await;
    let mut second = relay.connect_audio("CALL-W").await;

    // The first socket is closed as replaced.
    let mut close_code = None;
    while let Ok(Some(msg)) = tokio::time::timeout(Duration::from_secs(2), first.next()).await {
        match msg {
            Ok(Message::Close(frame)) => {
                close_code = frame.map(|f| u16::from(f.code));
                break;
            }
            Ok(_) => {}
            Err(_) => break,
        }
    }
    assert_eq!(close_code, Some(4000));

    // The second one gets the caller's audio.
    let audio = relay
        .engine
        .call_audio(&relay.session_id, "CALL-W")
        .await
        .unwrap();
    audio
        .from_caller
        .send(vec![3; FRAME_SAMPLES])
        .await
        .unwrap();
    let got = loop {
        match tokio::time::timeout(Duration::from_secs(2), second.next()).await {
            Ok(Some(Ok(Message::Binary(b)))) => break b,
            Ok(Some(Ok(_))) => continue,
            other => panic!("expected audio, got {other:?}"),
        }
    };
    assert_eq!(&got[..2], &3i16.to_le_bytes());

    // A malformed control message is ignored, not fatal.
    second.send(Message::Text("not json".into())).await.unwrap();
    let (status, _) = relay.post(&relay.calls_path("CALL-W", "end")).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn answered_call_without_audio_socket_ends_with_error() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path(), true);
    config.ensure_directories().unwrap();
    let db = Database::connect(&config.sqlite).await.unwrap();
    let engine = Arc::new(MockWhatsAppEngine::new());
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    engine.start_session("s1", tx).await.unwrap();
    engine
        .simulate_connected("s1", "5511999999999", "x@s.whatsapp.net")
        .await;
    tokio::spawn(async move { while rx.recv().await.is_some() {} });

    let events = EventBus::new(db, Arc::new(Notify::new()), 3);
    let manager = CallManager::with_timeouts(
        engine.clone(),
        events,
        true,
        Duration::from_millis(200),
        Duration::from_secs(60),
    );
    engine
        .simulate_incoming_call(
            "s1",
            IncomingCallInfo {
                call_id: "CALL-T".into(),
                from: "1@lid".into(),
                from_phone: None,
                from_name: None,
                is_video: false,
                at: Utc::now(),
            },
        )
        .await;
    manager
        .on_incoming(
            "s1",
            IncomingCallInfo {
                call_id: "CALL-T".into(),
                from: "1@lid".into(),
                from_phone: None,
                from_name: None,
                is_video: false,
                at: Utc::now(),
            },
        )
        .await;
    manager.accept("s1", "CALL-T").await.unwrap();
    assert_eq!(manager.list("s1").len(), 1);

    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(manager.list("s1").is_empty(), "call ended without a socket");
    assert_eq!(
        engine.call_state("s1", "CALL-T").await,
        Some(MockCallState::Ended)
    );
}

#[tokio::test]
async fn ringing_call_nobody_answers_is_forgotten() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path(), true);
    config.ensure_directories().unwrap();
    let db = Database::connect(&config.sqlite).await.unwrap();
    let engine = Arc::new(MockWhatsAppEngine::new());
    let events = EventBus::new(db, Arc::new(Notify::new()), 3);
    let manager = CallManager::with_timeouts(
        engine,
        events,
        true,
        Duration::from_secs(5),
        Duration::from_millis(100),
    );
    manager
        .on_incoming(
            "s1",
            IncomingCallInfo {
                call_id: "CALL-X".into(),
                from: "1@lid".into(),
                from_phone: None,
                from_name: None,
                is_video: true,
                at: Utc::now(),
            },
        )
        .await;
    assert_eq!(manager.list("s1").len(), 1);
    assert!(manager.list("s1")[0].is_video);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(manager.list("s1").is_empty());
}

fn call_info(call_id: &str) -> IncomingCallInfo {
    IncomingCallInfo {
        call_id: call_id.into(),
        from: "1@lid".into(),
        from_phone: None,
        from_name: None,
        is_video: false,
        at: Utc::now(),
    }
}

/// A call manager over the mock engine with session `s1` connected.
async fn manager_on_mock() -> (TempDir, Arc<MockWhatsAppEngine>, Arc<CallManager>) {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path(), true);
    config.ensure_directories().unwrap();
    let db = Database::connect(&config.sqlite).await.unwrap();
    let engine = Arc::new(MockWhatsAppEngine::new());
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    engine.start_session("s1", tx).await.unwrap();
    engine
        .simulate_connected("s1", "5511999999999", "x@s.whatsapp.net")
        .await;
    tokio::spawn(async move { while rx.recv().await.is_some() {} });
    let events = EventBus::new(db, Arc::new(Notify::new()), 3);
    let manager = CallManager::new(engine.clone(), events, true);
    (dir, engine, manager)
}

#[tokio::test]
async fn accept_finishes_even_if_the_client_gives_up() {
    let (_dir, engine, manager) = manager_on_mock().await;
    engine
        .simulate_incoming_call("s1", call_info("CALL-C"))
        .await;
    manager.on_incoming("s1", call_info("CALL-C")).await;
    engine.set_accept_delay(Duration::from_millis(300));

    let gave_up =
        tokio::time::timeout(Duration::from_millis(50), manager.accept("s1", "CALL-C")).await;
    assert!(gave_up.is_err(), "the request was abandoned mid-accept");

    tokio::time::sleep(Duration::from_millis(500)).await;
    let calls = manager.list("s1");
    assert_eq!(calls.len(), 1);
    assert_eq!(
        serde_json::to_value(calls[0].state).unwrap(),
        json!("active")
    );
    assert_eq!(
        engine.call_state("s1", "CALL-C").await,
        Some(MockCallState::Active)
    );
}

#[tokio::test]
async fn late_offer_for_an_ended_call_does_not_ring_again() {
    let (_dir, _engine, manager) = manager_on_mock().await;
    manager.on_incoming("s1", call_info("CALL-L")).await;
    manager
        .on_engine_ended("s1", "CALL-L", CallEndReason::Missed)
        .await;
    manager.on_incoming("s1", call_info("CALL-L")).await;
    assert!(manager.list("s1").is_empty());
}

#[tokio::test]
async fn failed_reject_still_closes_the_call() {
    let (_dir, _engine, manager) = manager_on_mock().await;
    // Known to the manager but not to the engine, so the engine refuses to reject it.
    manager.on_incoming("s1", call_info("CALL-E")).await;
    assert!(manager.reject("s1", "CALL-E").await.is_err());
    assert!(manager.list("s1").is_empty());
}

#[tokio::test]
async fn caller_hanging_up_during_accept_reports_hangup_remote() {
    let relay = Relay::start(true).await;
    relay.ring("CALL-D").await;
    relay.wait_listed("CALL-D", "ringing").await;
    relay.engine.hang_up_during_accept("CALL-D");
    let (status, _) = relay.post(&relay.calls_path("CALL-D", "accept")).await;
    assert_eq!(status, StatusCode::CONFLICT);
    let hook = relay.wait_hook("call.ended", "CALL-D").await;
    assert_eq!(hook["data"]["reason"], "hangup_remote");
}

#[tokio::test]
async fn logout_ends_calls_with_session_closed() {
    let relay = Relay::start(true).await;
    relay.ring("CALL-S").await;
    relay.wait_listed("CALL-S", "ringing").await;
    let (status, _) = relay.post(&relay.calls_path("CALL-S", "accept")).await;
    assert_eq!(status, StatusCode::OK);
    let mut ws = relay.connect_audio("CALL-S").await;

    let (status, _) = relay
        .post(&format!("/v1/sessions/{}/logout", relay.session_id))
        .await;
    assert!(status.is_success(), "{status}");
    let hook = relay.wait_hook("call.ended", "CALL-S").await;
    assert_eq!(hook["data"]["reason"], "session_closed");

    let mut notice = None;
    while let Ok(Some(Ok(msg))) = tokio::time::timeout(Duration::from_secs(2), ws.next()).await {
        if let Message::Text(text) = msg {
            notice = Some(serde_json::from_str::<Value>(&text).unwrap());
        }
    }
    assert_eq!(
        notice,
        Some(json!({"type": "ended", "reason": "session_closed"}))
    );
}
