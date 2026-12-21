//! WhatsApp voice calls: state, webhooks and the audio bridge.
//!
//! The engine reports ringing, answered and finished calls; this manager keeps the call table,
//! publishes `call.incoming` / `call.answered` / `call.ended`, answers and places calls through
//! the engine (see `outgoing`), and pairs each call with one audio WebSocket (see
//! `api::routes::calls`). Audio towards the other party is paced here, one 60 ms frame at a
//! time, with silence whenever nothing is queued.

pub mod audio;
mod outgoing;

pub use outgoing::{PlacedCall, phone_tail, validate_phone};

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::Serialize;
use thiserror::Error;
use tokio::sync::watch;
use tokio::time::MissedTickBehavior;
use tracing::{debug, info, warn};

use crate::core::events::EventBus;
use crate::engines::whatsapp::{
    CallAudioPorts, CallEndReason, EngineError, IncomingCallInfo, WhatsAppEngine,
};
use audio::{FRAME_DURATION, OutgoingQueue};

/// How long an answered call waits for its audio WebSocket before it is ended.
pub const DEFAULT_WS_WAIT: Duration = Duration::from_secs(5);
/// A ringing call nobody answered or ended is forgotten after this long.
pub const DEFAULT_RINGING_TTL: Duration = Duration::from_secs(120);
/// Upper bound on how long the engine may take to answer a call.
pub const ACCEPT_TIMEOUT: Duration = Duration::from_secs(30);
/// Ended calls are remembered this long, so a late or replayed offer cannot ring them again.
const RECENTLY_ENDED_TTL: Duration = Duration::from_secs(120);
/// Frames of the caller's voice kept while no WebSocket is connected (~5 s).
const INBOUND_BUFFER_FRAMES: usize = 84;
/// Frames between the pacer and the media engine. Small, so latency stays low.
const OUTBOUND_BUFFER_FRAMES: usize = 3;
/// An outgoing call nobody answers is given up after this long (reason `no_answer`).
pub const DEFAULT_RING_TIMEOUT: Duration = Duration::from_secs(45);
/// How long an answered outgoing call waits for its audio WebSocket. Longer than for incoming
/// calls: a client that opens the socket on `call.answered` pays the webhook's latency first.
pub const DEFAULT_OUTGOING_WS_WAIT: Duration = Duration::from_secs(20);

#[derive(Debug, Error)]
pub enum CallError {
    #[error("calls are disabled on this relay (set CALLS_ENABLED=true)")]
    Disabled,
    #[error("call not found: {0}")]
    NotFound(String),
    #[error("{0}")]
    Conflict(String),
    #[error("invalid phone number: {0}")]
    InvalidNumber(String),
    #[error("engine error: {0}")]
    Engine(#[from] EngineError),
}

type CallKey = (String, String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CallPhase {
    /// An incoming call is ringing here.
    Ringing,
    Accepting,
    Active,
    /// An outgoing call is ringing the callee.
    Calling,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CallDirection {
    Incoming,
    Outgoing,
}

impl CallDirection {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Incoming => "incoming",
            Self::Outgoing => "outgoing",
        }
    }
}

struct CallEntry {
    session_id: String,
    info: IncomingCallInfo,
    direction: CallDirection,
    /// Callee digits of an outgoing call.
    to: Option<String>,
    phase: CallPhase,
    accepted_at: Option<(Instant, DateTime<Utc>)>,
    media: Option<Arc<CallMedia>>,
}

/// Public view of a call, for `GET /v1/sessions/{id}/calls`.
#[derive(Debug, Clone, Serialize)]
pub struct CallView {
    pub session_id: String,
    pub call_id: String,
    pub direction: CallDirection,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
    pub from_phone: Option<String>,
    pub from_name: Option<String>,
    pub is_video: bool,
    pub state: CallPhase,
    pub ringing_at: String,
    pub accepted_at: Option<String>,
    pub duration_ms: Option<u64>,
    pub audio_connected: bool,
}

/// Result of a successful accept.
#[derive(Debug, Clone, Serialize)]
pub struct AcceptedCall {
    pub call_id: String,
    pub audio_ws: String,
}

/// The audio side of one answered call, shared by the pacer and the WebSocket.
pub struct CallMedia {
    queue: Mutex<OutgoingQueue>,
    inbound: async_channel::Receiver<Vec<i16>>,
    ended: watch::Sender<Option<CallEndReason>>,
    ws_conn: watch::Sender<u64>,
    next_conn: AtomicU64,
    /// Set once the other party is on the line. Agent audio sent earlier is dropped.
    answered: AtomicBool,
    /// Media of a call this relay placed (longer audio-socket grace).
    outgoing: bool,
}

impl CallMedia {
    fn new(inbound: async_channel::Receiver<Vec<i16>>) -> Self {
        Self {
            queue: Mutex::new(OutgoingQueue::new()),
            inbound,
            ended: watch::Sender::new(None),
            ws_conn: watch::Sender::new(0),
            next_conn: AtomicU64::new(0),
            answered: AtomicBool::new(false),
            outgoing: false,
        }
    }

    fn new_outgoing(inbound: async_channel::Receiver<Vec<i16>>) -> Self {
        Self {
            outgoing: true,
            ..Self::new(inbound)
        }
    }

    fn mark_answered(&self) {
        self.answered.store(true, Ordering::Release);
    }

    /// Whether the other party is on the line (an outgoing call may still be ringing).
    pub fn is_answered(&self) -> bool {
        self.answered.load(Ordering::Acquire)
    }

    fn queue(&self) -> MutexGuard<'_, OutgoingQueue> {
        self.queue.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Queue agent audio (raw s16le mono 16 kHz bytes, any length). Dropped until answered.
    pub fn push_outgoing(&self, pcm: &[u8]) {
        if self.is_answered() {
            self.queue().push_pcm_bytes(pcm);
        }
    }

    /// Drop all queued agent audio (barge-in).
    pub fn clear_outgoing(&self) {
        self.queue().clear();
    }

    /// Samples of agent audio still waiting to be played.
    pub fn queued_samples(&self) -> usize {
        self.queue().queued_samples()
    }

    /// The caller's voice, one 60 ms frame per item.
    pub fn inbound(&self) -> &async_channel::Receiver<Vec<i16>> {
        &self.inbound
    }

    /// Resolves with the reason once the call has ended.
    pub fn ended(&self) -> watch::Receiver<Option<CallEndReason>> {
        self.ended.subscribe()
    }

    /// Resolves when another WebSocket takes this call over.
    pub fn connection(&self) -> watch::Receiver<u64> {
        self.ws_conn.subscribe()
    }

    fn next_frame(&self) -> Vec<i16> {
        self.queue().next_frame()
    }
}

/// A connected audio WebSocket's claim on a call.
pub struct AudioBinding {
    pub media: Arc<CallMedia>,
    pub conn_id: u64,
}

pub struct CallManager {
    engine: Arc<dyn WhatsAppEngine>,
    events: EventBus,
    enabled: bool,
    ws_wait: Duration,
    ringing_ttl: Duration,
    /// Milliseconds an outgoing call may ring before it is given up.
    ring_timeout_ms: AtomicU64,
    /// Milliseconds an answered outgoing call waits for its audio WebSocket.
    outgoing_ws_wait_ms: AtomicU64,
    calls: Mutex<HashMap<CallKey, CallEntry>>,
    recently_ended: Mutex<HashMap<CallKey, Instant>>,
    /// Sessions with an outgoing call being placed (no call id yet).
    placing: Mutex<HashSet<String>>,
    /// Sessions closed while one of their calls was being placed: the call is ended on arrival.
    closed_while_placing: Mutex<HashSet<String>>,
    /// Orders call webhooks of one call: `call.answered` is never published after `call.ended`.
    publish_order: tokio::sync::Mutex<()>,
}

fn key(session_id: &str, call_id: &str) -> CallKey {
    (session_id.to_string(), call_id.to_string())
}

pub fn audio_ws_path(session_id: &str, call_id: &str) -> String {
    format!("/v1/sessions/{session_id}/calls/{call_id}/audio")
}

impl CallManager {
    pub fn new(engine: Arc<dyn WhatsAppEngine>, events: EventBus, enabled: bool) -> Arc<Self> {
        Self::with_timeouts(
            engine,
            events,
            enabled,
            DEFAULT_WS_WAIT,
            DEFAULT_RINGING_TTL,
        )
    }

    pub fn with_timeouts(
        engine: Arc<dyn WhatsAppEngine>,
        events: EventBus,
        enabled: bool,
        ws_wait: Duration,
        ringing_ttl: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            engine,
            events,
            enabled,
            ws_wait,
            ringing_ttl,
            ring_timeout_ms: AtomicU64::new(DEFAULT_RING_TIMEOUT.as_millis() as u64),
            outgoing_ws_wait_ms: AtomicU64::new(DEFAULT_OUTGOING_WS_WAIT.as_millis() as u64),
            calls: Mutex::new(HashMap::new()),
            recently_ended: Mutex::new(HashMap::new()),
            placing: Mutex::new(HashSet::new()),
            closed_while_placing: Mutex::new(HashSet::new()),
            publish_order: tokio::sync::Mutex::new(()),
        })
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// How long outgoing calls placed from now on may ring (default 45 s).
    pub fn set_ring_timeout(&self, timeout: Duration) {
        self.ring_timeout_ms
            .store(timeout.as_millis() as u64, Ordering::Relaxed);
    }

    fn ring_timeout(&self) -> Duration {
        Duration::from_millis(self.ring_timeout_ms.load(Ordering::Relaxed))
    }

    /// How long an answered outgoing call waits for its audio WebSocket (default 20 s).
    pub fn set_outgoing_ws_wait(&self, wait: Duration) {
        self.outgoing_ws_wait_ms
            .store(wait.as_millis() as u64, Ordering::Relaxed);
    }

    fn ws_wait_for(&self, media: &CallMedia) -> Duration {
        if media.outgoing {
            Duration::from_millis(self.outgoing_ws_wait_ms.load(Ordering::Relaxed))
        } else {
            self.ws_wait
        }
    }

    fn table(&self) -> MutexGuard<'_, HashMap<CallKey, CallEntry>> {
        self.calls.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn ensure_enabled(&self) -> Result<(), CallError> {
        if self.enabled {
            Ok(())
        } else {
            Err(CallError::Disabled)
        }
    }

    /// The engine reports a ringing call.
    pub async fn on_incoming(self: &Arc<Self>, session_id: &str, info: IncomingCallInfo) {
        if !self.enabled {
            return;
        }
        let k = key(session_id, &info.call_id);
        if self.ended_recently(&k) {
            debug!(session_id, call_id = %info.call_id, "offer for a call that already ended ignored");
            return;
        }
        if self.has_outgoing_call(session_id) {
            // One call per session: the line is busy with a call we placed (or are placing).
            info!(session_id, call_id = %info.call_id, "incoming call rejected: an outgoing call is on");
            if let Err(err) = self.engine.reject_call(session_id, &info.call_id).await {
                debug!(session_id, call_id = %info.call_id, error = %err, "could not reject incoming call");
            }
            return;
        }
        {
            let mut table = self.table();
            if table.contains_key(&k) {
                debug!(session_id, call_id = %info.call_id, "duplicate incoming call ignored");
                return;
            }
            table.insert(
                k.clone(),
                CallEntry {
                    session_id: session_id.to_string(),
                    info: info.clone(),
                    direction: CallDirection::Incoming,
                    to: None,
                    phase: CallPhase::Ringing,
                    accepted_at: None,
                    media: None,
                },
            );
        }
        info!(session_id, call_id = %info.call_id, is_video = info.is_video, "incoming call");
        let mut data = serde_json::json!({
            "session_id": session_id,
            "call_id": info.call_id,
            "from": info.from,
            "from_phone": info.from_phone,
            "is_video": info.is_video,
            "at": info.at.to_rfc3339(),
        });
        if let Some(name) = info.from_name.as_ref() {
            data["from_name"] = serde_json::Value::String(name.clone());
        }
        let order = self.publish_order.lock().await;
        let published = self.events.publish("call.incoming", session_id, data).await;
        drop(order);
        if let Err(err) = published {
            warn!(session_id, error = %err, "failed to publish call.incoming");
        }

        let manager = Arc::clone(self);
        tokio::spawn(async move {
            tokio::time::sleep(manager.ringing_ttl).await;
            let stale = {
                let mut table = manager.table();
                match table.get(&k) {
                    Some(entry) if entry.phase == CallPhase::Ringing => table.remove(&k),
                    _ => None,
                }
            };
            if let Some(entry) = stale {
                manager.finish(entry, CallEndReason::Missed).await;
            }
        });
    }

    /// The engine reports that a call ended on its own.
    pub async fn on_engine_ended(&self, session_id: &str, call_id: &str, reason: CallEndReason) {
        let entry = self.table().remove(&key(session_id, call_id));
        if let Some(entry) = entry {
            self.finish(entry, reason).await;
        }
    }

    /// Answer a ringing call. Audio flows once the audio WebSocket connects.
    ///
    /// The work runs on its own task, so a client that gives up on the HTTP request cannot
    /// leave the call half answered.
    pub async fn accept(
        self: &Arc<Self>,
        session_id: &str,
        call_id: &str,
    ) -> Result<AcceptedCall, CallError> {
        self.ensure_enabled()?;
        let manager = Arc::clone(self);
        let (sid, cid) = (session_id.to_string(), call_id.to_string());
        tokio::spawn(async move { manager.accept_inner(&sid, &cid).await })
            .await
            .map_err(|e| {
                CallError::Engine(EngineError::Protocol(format!("accept task failed: {e}")))
            })?
    }

    async fn accept_inner(
        self: &Arc<Self>,
        session_id: &str,
        call_id: &str,
    ) -> Result<AcceptedCall, CallError> {
        let k = key(session_id, call_id);
        let (out_tx, out_rx) = async_channel::bounded(OUTBOUND_BUFFER_FRAMES);
        let (in_tx, in_rx) = async_channel::bounded(INBOUND_BUFFER_FRAMES);
        let media = Arc::new(CallMedia::new(in_rx));
        {
            let mut table = self.table();
            let entry = table
                .get_mut(&k)
                .ok_or_else(|| CallError::NotFound(call_id.to_string()))?;
            if entry.phase != CallPhase::Ringing {
                return Err(CallError::Conflict(format!(
                    "call {call_id} was already answered"
                )));
            }
            entry.phase = CallPhase::Accepting;
            entry.media = Some(Arc::clone(&media));
        }
        tokio::spawn(run_pacer(Arc::clone(&media), out_tx));

        let ports = CallAudioPorts {
            outbound: out_rx,
            inbound: in_tx,
        };
        let answered = tokio::time::timeout(
            ACCEPT_TIMEOUT,
            self.engine.accept_call(session_id, call_id, ports),
        )
        .await
        .unwrap_or_else(|_| {
            Err(EngineError::Protocol(
                "timed out answering the call".to_string(),
            ))
        });
        if let Err(err) = answered {
            let (reason, result) = match err {
                EngineError::CallEnded(reason) => (
                    reason,
                    Err(CallError::Conflict(format!(
                        "call {call_id} ended before it was answered"
                    ))),
                ),
                other => {
                    warn!(session_id, call_id, error = %other, "failed to accept call");
                    // Best effort: do not leave the call ringing or half answered.
                    let _ = self.engine.end_call(session_id, call_id).await;
                    (CallEndReason::Error, Err(other.into()))
                }
            };
            if let Some(entry) = self.take_if_media(&k, &media) {
                self.finish(entry, reason).await;
            }
            return result;
        }

        let still_ours = {
            let mut table = self.table();
            match table.get_mut(&k) {
                Some(entry) if same_media(entry, &media) => {
                    entry.phase = CallPhase::Active;
                    entry.accepted_at = Some((Instant::now(), Utc::now()));
                    media.mark_answered();
                    true
                }
                _ => false,
            }
        };
        if !still_ours {
            // The call ended (or was ended) while the engine was answering it.
            let _ = self.engine.end_call(session_id, call_id).await;
            return Err(CallError::Conflict(format!(
                "call {call_id} ended while it was being answered"
            )));
        }
        info!(session_id, call_id, "call accepted");
        self.spawn_ws_watchdog(k, media);
        Ok(AcceptedCall {
            call_id: call_id.to_string(),
            audio_ws: audio_ws_path(session_id, call_id),
        })
    }

    /// Decline a ringing call.
    pub async fn reject(&self, session_id: &str, call_id: &str) -> Result<(), CallError> {
        self.ensure_enabled()?;
        let k = key(session_id, call_id);
        match self.table().get(&k).map(|e| e.phase) {
            None => return Err(CallError::NotFound(call_id.to_string())),
            Some(CallPhase::Ringing) => {}
            Some(CallPhase::Calling) => {
                return Err(CallError::Conflict(format!(
                    "call {call_id} is an outgoing call; use end"
                )));
            }
            Some(_) => {
                return Err(CallError::Conflict(format!(
                    "call {call_id} was already answered; use end"
                )));
            }
        }
        let rejected = self.engine.reject_call(session_id, call_id).await;
        let reason = match &rejected {
            Ok(()) => CallEndReason::Rejected,
            Err(err) => {
                warn!(session_id, call_id, error = %err, "engine failed to reject call");
                CallEndReason::Error
            }
        };
        let entry = self.table().remove(&k);
        if let Some(entry) = entry {
            self.finish(entry, reason).await;
        }
        rejected.map_err(CallError::from)
    }

    /// End every call of a session that is going away (logout, delete, reconnect, disconnect).
    pub async fn end_all_for_session(&self, session_id: &str, reason: CallEndReason) {
        self.mark_closed_if_placing(session_id);
        let entries: Vec<CallEntry> = {
            let mut table = self.table();
            let keys: Vec<CallKey> = table
                .keys()
                .filter(|(sid, _)| sid == session_id)
                .cloned()
                .collect();
            keys.iter().filter_map(|k| table.remove(k)).collect()
        };
        for entry in entries {
            let call_id = entry.info.call_id.clone();
            let answered = entry.phase != CallPhase::Ringing;
            self.finish(entry, reason).await;
            if answered && let Err(err) = self.engine.end_call(session_id, &call_id).await {
                debug!(session_id, call_id, error = %err, "engine could not end call of closing session");
            }
        }
    }

    fn ended_recently(&self, k: &CallKey) -> bool {
        let recent = self
            .recently_ended
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        recent
            .get(k)
            .is_some_and(|at| at.elapsed() < RECENTLY_ENDED_TTL)
    }

    fn remember_ended(&self, k: CallKey) {
        let mut recent = self
            .recently_ended
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        recent.retain(|_, at| at.elapsed() < RECENTLY_ENDED_TTL);
        recent.insert(k, Instant::now());
    }

    /// Hang up an answered call, or stop ringing an outgoing one.
    pub async fn end(&self, session_id: &str, call_id: &str) -> Result<(), CallError> {
        self.ensure_enabled()?;
        let k = key(session_id, call_id);
        let entry = {
            let mut table = self.table();
            match table.get(&k).map(|e| e.phase) {
                None => return Err(CallError::NotFound(call_id.to_string())),
                Some(CallPhase::Ringing) => {
                    return Err(CallError::Conflict(format!(
                        "call {call_id} is still ringing; use reject"
                    )));
                }
                Some(_) => table.remove(&k),
            }
        };
        if let Some(entry) = entry {
            self.finish(entry, CallEndReason::HangupLocal).await;
        }
        if let Err(err) = self.engine.end_call(session_id, call_id).await {
            warn!(session_id, call_id, error = %err, "engine failed to end call");
        }
        Ok(())
    }

    /// Calls known on a session (ringing and answered).
    pub fn list(&self, session_id: &str) -> Vec<CallView> {
        let table = self.table();
        let mut views: Vec<CallView> = table
            .values()
            .filter(|e| e.session_id == session_id)
            .map(|e| CallView {
                session_id: e.session_id.clone(),
                call_id: e.info.call_id.clone(),
                direction: e.direction,
                from: (!e.info.from.is_empty()).then(|| e.info.from.clone()),
                to: e.to.clone(),
                from_phone: e.info.from_phone.clone(),
                from_name: e.info.from_name.clone(),
                is_video: e.info.is_video,
                state: e.phase,
                ringing_at: e.info.at.to_rfc3339(),
                accepted_at: e.accepted_at.map(|(_, at)| at.to_rfc3339()),
                duration_ms: e
                    .accepted_at
                    .map(|(started, _)| started.elapsed().as_millis() as u64),
                audio_connected: e.media.as_ref().is_some_and(|m| *m.ws_conn.borrow() != 0),
            })
            .collect();
        views.sort_by(|a, b| a.ringing_at.cmp(&b.ringing_at));
        views
    }

    /// The audio side of an answered call, or why there is none.
    pub fn audio_media(
        &self,
        session_id: &str,
        call_id: &str,
    ) -> Result<Arc<CallMedia>, CallError> {
        self.ensure_enabled()?;
        let table = self.table();
        let entry = table
            .get(&key(session_id, call_id))
            .ok_or_else(|| CallError::NotFound(call_id.to_string()))?;
        match (&entry.phase, &entry.media) {
            (CallPhase::Active | CallPhase::Calling, Some(media)) => Ok(Arc::clone(media)),
            _ => Err(CallError::Conflict(format!(
                "call {call_id} has not been accepted"
            ))),
        }
    }

    /// Bind an audio WebSocket to an answered call, replacing any earlier one.
    pub fn attach_audio(&self, session_id: &str, call_id: &str) -> Result<AudioBinding, CallError> {
        let media = self.audio_media(session_id, call_id)?;
        let conn_id = media.next_conn.fetch_add(1, Ordering::AcqRel) + 1;
        media.ws_conn.send_replace(conn_id);
        Ok(AudioBinding { media, conn_id })
    }

    /// An audio WebSocket closed. If it was still the call's current one, the call gets the
    /// same grace period as after accept to reconnect before it is ended.
    pub fn detach_audio(self: &Arc<Self>, session_id: &str, call_id: &str, binding: &AudioBinding) {
        let released = binding.media.ws_conn.send_if_modified(|current| {
            if *current == binding.conn_id {
                *current = 0;
                true
            } else {
                false
            }
        });
        // A socket closed while an outgoing call still rings gets its grace period on answer.
        if released && binding.media.is_answered() && binding.media.ended.borrow().is_none() {
            self.spawn_ws_watchdog(key(session_id, call_id), Arc::clone(&binding.media));
        }
    }

    fn spawn_ws_watchdog(self: &Arc<Self>, k: CallKey, media: Arc<CallMedia>) {
        let manager = Arc::clone(self);
        tokio::spawn(async move {
            let mut conn = media.ws_conn.subscribe();
            let wait = manager.ws_wait_for(&media);
            let connected = matches!(
                tokio::time::timeout(wait, conn.wait_for(|c| *c != 0)).await,
                Ok(Ok(_))
            );
            if connected {
                return;
            }
            let entry = manager.take_if_media(&k, &media);
            if let Some(entry) = entry {
                warn!(session_id = %k.0, call_id = %k.1, "no audio WebSocket; ending call");
                manager.finish(entry, CallEndReason::Error).await;
                if let Err(err) = manager.engine.end_call(&k.0, &k.1).await {
                    warn!(session_id = %k.0, call_id = %k.1, error = %err, "engine failed to end call");
                }
            }
        });
    }

    fn take_if_media(&self, k: &CallKey, media: &Arc<CallMedia>) -> Option<CallEntry> {
        let mut table = self.table();
        match table.get(k) {
            Some(entry) if same_media(entry, media) => table.remove(k),
            _ => None,
        }
    }

    async fn finish(&self, entry: CallEntry, reason: CallEndReason) {
        self.remember_ended(key(&entry.session_id, &entry.info.call_id));
        if let Some(media) = entry.media.as_ref() {
            media.ended.send_replace(Some(reason));
        }
        let outgoing = entry.direction == CallDirection::Outgoing;
        let duration_ms = entry
            .accepted_at
            .map(|(started, _)| started.elapsed().as_millis() as u64)
            .or(outgoing.then_some(0));
        info!(
            session_id = %entry.session_id,
            call_id = %entry.info.call_id,
            direction = entry.direction.as_str(),
            reason = reason.as_str(),
            duration_ms,
            "call ended"
        );
        let mut data = serde_json::json!({
            "session_id": entry.session_id,
            "call_id": entry.info.call_id,
            "direction": entry.direction.as_str(),
            "reason": reason.as_str(),
            "at": Utc::now().to_rfc3339(),
        });
        if let Some(to) = entry.to.as_ref() {
            data["to"] = serde_json::Value::String(to.clone());
        }
        if let Some(ms) = duration_ms {
            data["duration_ms"] = serde_json::Value::from(ms);
        }
        let order = self.publish_order.lock().await;
        let published = self
            .events
            .publish("call.ended", &entry.session_id, data)
            .await;
        drop(order);
        if let Err(err) = published {
            warn!(session_id = %entry.session_id, error = %err, "failed to publish call.ended");
        }
    }
}

fn same_media(entry: &CallEntry, media: &Arc<CallMedia>) -> bool {
    entry.media.as_ref().is_some_and(|m| Arc::ptr_eq(m, media))
}

/// Feed the engine one frame every 60 ms: queued agent audio, or silence.
async fn run_pacer(media: Arc<CallMedia>, out: async_channel::Sender<Vec<i16>>) {
    let mut ended = media.ended();
    let mut tick = tokio::time::interval(FRAME_DURATION);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = tick.tick() => {
                let frame = media.next_frame();
                // Bounded and lossy: if the engine falls behind, the oldest frame goes first,
                // so the caller never hears audio that is late by more than a few frames.
                if out.force_send(frame).is_err() {
                    break;
                }
            }
            _ = ended.wait_for(Option::is_some) => break,
        }
    }
    out.close();
}
