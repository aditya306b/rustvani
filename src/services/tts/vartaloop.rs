//! Vartaloop streaming TTS (Hindi / Hinglish, built for phone agents) as a
//! [`TtsSynthesizer`]. Pair it with
//! [`SynthTtsHandler`](super::synth_handler::SynthTtsHandler) in a pipeline.
//!
//! Wire protocol (docs.vartaloop.ai, read Dec 2026 for the Python agent):
//!
//! - `wss://api.vartaloop.ai/v1/tts/stream`, header `x-api-key: <key>`.
//! - Send one JSON request: `{"text", "voice", "format": "pcm16",
//!   "sample_rate": 24000, "profile": "telephony", "request_id"}`.
//! - Receive binary PCM16 LE frames at 24 kHz (first one 3,840 B = 80 ms) and
//!   JSON events: `start`, `chunk`, `first_audio_ms`, `chunk_end`, `end`,
//!   `error` (`status: 503` with `retry_after` when busy).
//! - There is no cancel message: closing the socket stops synthesis. Dropping
//!   the returned [`PcmChunks`] receiver makes the reader task close it, which
//!   is how barge-in cancels here.
//! - One socket carries many utterances, served in order ("Send the next
//!   utterance any time; it queues behind the current one on this
//!   connection", docs.vartaloop.ai/api/websocket, read 28 Dec 2026). Binary
//!   frames carry no request id, so audio belongs to the oldest unfinished
//!   utterance.
//!
//! Two synthesizers:
//! - [`VartaloopTts`]: a new socket per utterance (shared across calls; used
//!   for one-off clips such as fillers).
//! - [`VartaloopSession`]: one call's warm socket, opened when the call starts
//!   and reused for every sentence; on barge-in it closes (synthesis stops)
//!   and reconnects at once for the next turn, as the docs' voice-agent guide
//!   describes. Saves the connect + TLS handshake (~200 ms measured) on every
//!   sentence and lets the next sentence be queued while one still streams.

use async_trait::async_trait;
use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use serde_json::json;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;

use crate::error::{PipecatError, Result};

use super::synth::{Pcm, PcmChunks, TtsSynthesizer};

#[derive(Debug, Clone)]
pub struct VartaloopTtsConfig {
    pub api_key: String,
    pub url: String,
    pub voice: String,
    pub profile: String,
    /// Attempts when the service answers 503 busy (before any audio).
    pub attempts: u32,
    /// PCM16 rate asked for: 24000 (default), 16000 or 8000. A phone leg at
    /// 8 kHz can take 8000 directly (no resampling here).
    pub sample_rate: u32,
    /// `digits` field: "en" reads numbers in English, "hi" (the API default) in Hindi.
    pub digits: Option<String>,
}

impl Default for VartaloopTtsConfig {
    fn default() -> Self {
        Self {
            api_key: String::new(),
            url: "wss://api.vartaloop.ai/v1/tts/stream".into(),
            voice: "saanvi".into(),
            profile: "telephony".into(),
            attempts: 3,
            sample_rate: 24_000,
            digits: None,
        }
    }
}

pub struct VartaloopTts {
    config: VartaloopTtsConfig,
}

impl VartaloopTts {
    pub fn new(config: VartaloopTtsConfig) -> Result<Self> {
        if config.api_key.is_empty() {
            return Err(PipecatError::pipeline("VARTALOOP_API_KEY is not set"));
        }
        Ok(Self { config })
    }

    pub fn request(&self, text: &str, voice: &str) -> serde_json::Value {
        let voice = if voice.is_empty() { self.config.voice.as_str() } else { voice };
        request_json(&self.config, text, voice)
    }
}

fn request_json(cfg: &VartaloopTtsConfig, text: &str, voice: &str) -> serde_json::Value {
    let voice = if voice.is_empty() { cfg.voice.as_str() } else { voice };
    let mut v = json!({
        "text": text,
        "voice": voice,
        "format": "pcm16",
        "sample_rate": cfg.sample_rate,
        "profile": cfg.profile,
        "request_id": format!("rv-{}", uuid::Uuid::new_v4().simple()),
    });
    if let Some(d) = cfg.digits.as_deref().filter(|d| !d.is_empty()) {
        v["digits"] = json!(d);
    }
    v
}

/// What one JSON event means for the reader.
#[derive(Debug, PartialEq)]
pub(crate) enum Event {
    End,
    Busy { retry_after_s: f64 },
    Fatal(String),
    Other,
}

pub(crate) fn classify(text: &str) -> Event {
    let v: serde_json::Value = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(_) => return Event::Other,
    };
    match v.get("type").and_then(|t| t.as_str()) {
        Some("end") => Event::End,
        Some("error") => {
            if v.get("status").and_then(|s| s.as_u64()) == Some(503) {
                Event::Busy { retry_after_s: v.get("retry_after").and_then(|r| r.as_f64()).unwrap_or(1.0) }
            } else {
                Event::Fatal(v.to_string())
            }
        }
        _ => Event::Other,
    }
}

async fn stream_once(
    url: &str,
    api_key: &str,
    request: &serde_json::Value,
    tx: &mpsc::Sender<Result<Bytes>>,
) -> std::result::Result<bool, Event> {
    // Ok(true) = finished; Ok(false) = receiver dropped (interrupted); Err = busy/fatal.
    let mut req = url.into_client_request().map_err(|e| Event::Fatal(e.to_string()))?;
    req.headers_mut().insert("x-api-key", api_key.parse().map_err(|_| Event::Fatal("bad api key header".into()))?);
    let (ws, _) = tokio_tungstenite::connect_async(req).await.map_err(|e| Event::Fatal(format!("connect: {e}")))?;
    let (mut sink, mut stream) = ws.split();
    sink.send(Message::Text(request.to_string().into())).await.map_err(|e| Event::Fatal(e.to_string()))?;
    let mut sent_audio = false;
    loop {
        let msg = tokio::select! {
            m = stream.next() => m,
            _ = tx.closed() => {
                let _ = sink.close().await; // no cancel message exists: closing stops synthesis
                return Ok(false);
            }
        };
        match msg {
            Some(Ok(Message::Binary(b))) => {
                sent_audio = true;
                if tx.send(Ok(Bytes::from(b.to_vec()))).await.is_err() {
                    let _ = sink.close().await;
                    return Ok(false);
                }
            }
            Some(Ok(Message::Text(t))) => match classify(t.as_str()) {
                Event::End => {
                    let _ = sink.close().await;
                    return Ok(true);
                }
                Event::Busy { retry_after_s } if !sent_audio => return Err(Event::Busy { retry_after_s }),
                Event::Busy { .. } => return Err(Event::Fatal("busy mid-utterance".into())),
                Event::Fatal(e) => return Err(Event::Fatal(e)),
                Event::Other => {}
            },
            Some(Ok(Message::Close(_))) | None => return Ok(true),
            Some(Ok(_)) => {}
            Some(Err(e)) => return Err(Event::Fatal(e.to_string())),
        }
    }
}

#[async_trait]
impl TtsSynthesizer for VartaloopTts {
    fn name(&self) -> &'static str {
        "vartaloop"
    }

    fn model(&self) -> String {
        format!("vartaloop/{}", self.config.voice)
    }

    fn supports(&self, lang: &str) -> bool {
        let l = lang.to_ascii_lowercase();
        l.starts_with("hi") || l.starts_with("en")
    }

    fn streams(&self) -> bool {
        true
    }

    async fn synthesize(&self, text: &str, lang: &str, voice: &str, pace: f32, sample_rate: u32) -> Result<Pcm> {
        let mut s = self.synthesize_streaming(text, lang, voice, pace, sample_rate).await?;
        let mut out = Vec::new();
        while let Some(c) = s.chunks.recv().await {
            out.extend_from_slice(&c?);
        }
        Ok(Pcm { samples: Bytes::from(out), rate: s.rate, channels: 1 })
    }

    async fn synthesize_streaming(&self, text: &str, _lang: &str, voice: &str, _pace: f32, _sample_rate: u32) -> Result<PcmChunks> {
        let (tx, rx) = mpsc::channel(64);
        let request = self.request(text, voice);
        let (url, key, attempts) = (self.config.url.clone(), self.config.api_key.clone(), self.config.attempts.max(1));
        tokio::spawn(async move {
            for attempt in 0..attempts {
                match stream_once(&url, &key, &request, &tx).await {
                    Ok(_) => return,
                    Err(Event::Busy { retry_after_s }) if attempt + 1 < attempts => {
                        tokio::time::sleep(std::time::Duration::from_secs_f64(retry_after_s + 0.1 * attempt as f64)).await;
                    }
                    Err(e) => {
                        let msg = match e {
                            Event::Fatal(m) => m,
                            other => format!("{other:?}"),
                        };
                        let _ = tx.send(Err(PipecatError::pipeline(format!("Vartaloop: {msg}")))).await;
                        return;
                    }
                }
            }
        });
        Ok(PcmChunks { rate: self.config.sample_rate, channels: 1, chunks: rx })
    }
}

// ---------------------------------------------------------------------------
// VartaloopSession: one warm socket per call
// ---------------------------------------------------------------------------

type Ws = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

struct Speak {
    request: serde_json::Value,
    out: mpsc::Sender<Result<Bytes>>,
    got_audio: bool,
    busy_retries: u32,
}

/// Counters a server can put in its call record.
#[derive(Debug, Clone, Default)]
pub struct VartaloopSessionStats {
    /// Connect (TCP + TLS + upgrade) times, in ms, in order.
    pub connects_ms: Vec<u64>,
    /// Times the socket was closed to stop synthesis (barge-in).
    pub cancels: u32,
    pub utterances: u32,
    pub errors: u32,
}

/// A call's Vartaloop connection, connected when created and reused for every
/// utterance. Implements [`TtsSynthesizer`]: each `synthesize_streaming` queues
/// one utterance on the socket right away (so a caller can ask for the next
/// sentence while the current one still streams), and its audio comes back on
/// the returned receiver in order. Dropping any receiver before its audio has
/// ended (an interruption) closes the socket, which stops synthesis and drops
/// everything queued, and opens a new socket for the next turn.
pub struct VartaloopSession {
    config: VartaloopTtsConfig,
    tx: mpsc::UnboundedSender<Speak>,
    stats: std::sync::Arc<std::sync::Mutex<VartaloopSessionStats>>,
}

impl VartaloopSession {
    /// Starts the session task and connects at once (warm before the first sentence).
    pub fn start(config: VartaloopTtsConfig) -> Result<Self> {
        if config.api_key.is_empty() {
            return Err(PipecatError::pipeline("VARTALOOP_API_KEY is not set"));
        }
        let (tx, rx) = mpsc::unbounded_channel();
        let stats = std::sync::Arc::new(std::sync::Mutex::new(VartaloopSessionStats::default()));
        tokio::spawn(run_session(config.clone(), rx, stats.clone()));
        Ok(Self { config, tx, stats })
    }

    pub fn stats(&self) -> VartaloopSessionStats {
        self.stats.lock().unwrap().clone()
    }

    pub fn stats_handle(&self) -> std::sync::Arc<std::sync::Mutex<VartaloopSessionStats>> {
        self.stats.clone()
    }
}

async fn connect(cfg: &VartaloopTtsConfig) -> std::result::Result<Ws, String> {
    let mut req = cfg.url.as_str().into_client_request().map_err(|e| e.to_string())?;
    req.headers_mut().insert("x-api-key", cfg.api_key.parse().map_err(|_| "bad api key header".to_string())?);
    let (ws, _) = tokio_tungstenite::connect_async(req).await.map_err(|e| format!("connect: {e}"))?;
    Ok(ws)
}

async fn run_session(
    cfg: VartaloopTtsConfig,
    mut rx: mpsc::UnboundedReceiver<Speak>,
    stats: std::sync::Arc<std::sync::Mutex<VartaloopSessionStats>>,
) {
    use std::collections::VecDeque;
    use std::time::{Duration, Instant};

    let mut ws: Option<Ws> = None;
    // Sent and not yet ended, oldest first: binary audio goes to the front.
    let mut inflight: VecDeque<Speak> = VecDeque::new();
    let mut want_connect = true; // connect eagerly at start and after a cancel
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last_traffic = Instant::now();

    loop {
        if ws.is_none() && (want_connect || !inflight.is_empty()) {
            let t = Instant::now();
            match connect(&cfg).await {
                Ok(mut s) => {
                    let ms = t.elapsed().as_millis() as u64;
                    log::info!("vartaloop session: connected in {ms} ms");
                    stats.lock().unwrap().connects_ms.push(ms);
                    // Re-send whatever was queued on the old socket and never spoken.
                    let mut failed = false;
                    for sp in inflight.iter() {
                        if s.send(Message::Text(sp.request.to_string().into())).await.is_err() {
                            failed = true;
                            break;
                        }
                    }
                    if failed {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        continue;
                    }
                    ws = Some(s);
                    last_traffic = Instant::now();
                }
                Err(e) => {
                    log::error!("vartaloop session: {e}");
                    stats.lock().unwrap().errors += 1;
                    for sp in inflight.drain(..) {
                        let _ = sp.out.try_send(Err(PipecatError::pipeline(format!("Vartaloop: {e}"))));
                    }
                    // Fail what is waiting too, rather than spin on a dead endpoint.
                    while let Ok(sp) = rx.try_recv() {
                        let _ = sp.out.try_send(Err(PipecatError::pipeline(format!("Vartaloop: {e}"))));
                    }
                    want_connect = false;
                }
            }
        }

        tokio::select! {
            biased;
            cmd = rx.recv() => {
                let Some(sp) = cmd else { break };
                if sp.out.is_closed() {
                    continue;
                }
                stats.lock().unwrap().utterances += 1;
                if let Some(s) = ws.as_mut() {
                    if s.send(Message::Text(sp.request.to_string().into())).await.is_err() {
                        ws = None; // reconnect at the top and re-send all in flight
                    }
                    last_traffic = Instant::now();
                }
                inflight.push_back(sp);
            }
            msg = async { ws.as_mut().unwrap().next().await }, if ws.is_some() => {
                last_traffic = Instant::now();
                match msg {
                    Some(Ok(Message::Binary(b))) => {
                        if let Some(front) = inflight.front_mut() {
                            front.got_audio = true;
                            if front.out.send(Ok(Bytes::from(b.to_vec()))).await.is_err() {
                                cancel(&mut ws, &mut inflight, &stats).await;
                                want_connect = true;
                            }
                        }
                    }
                    Some(Ok(Message::Text(t))) => match classify(t.as_str()) {
                        Event::End => { inflight.pop_front(); }
                        Event::Busy { retry_after_s } => {
                            // Nothing billed. Order matters, so close and re-send everything
                            // still queued once the service has room (front first).
                            let front_spoke = inflight.front().map(|f| f.got_audio).unwrap_or(false);
                            let retries = inflight.front().map(|f| f.busy_retries).unwrap_or(0);
                            if front_spoke || retries + 1 >= cfg.attempts.max(1) {
                                if let Some(f) = inflight.pop_front() {
                                    let _ = f.out.try_send(Err(PipecatError::pipeline("Vartaloop: busy")));
                                }
                                stats.lock().unwrap().errors += 1;
                            } else if let Some(f) = inflight.front_mut() {
                                f.busy_retries += 1;
                            }
                            if let Some(mut s) = ws.take() { let _ = s.close(None).await; }
                            tokio::time::sleep(Duration::from_secs_f64(retry_after_s.clamp(0.1, 3.0))).await;
                        }
                        Event::Fatal(e) => {
                            log::error!("vartaloop session: {e}");
                            stats.lock().unwrap().errors += 1;
                            if let Some(f) = inflight.pop_front() {
                                let _ = f.out.try_send(Err(PipecatError::pipeline(format!("Vartaloop: {e}"))));
                            }
                        }
                        Event::Other => {}
                    },
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => {
                        // The service closed the socket. An utterance cut mid-audio can't be
                        // resumed cleanly: end it; re-send the rest on a new socket.
                        ws = None;
                        if inflight.front().map(|f| f.got_audio).unwrap_or(false) {
                            inflight.pop_front();
                        }
                        if !inflight.is_empty() {
                            log::warn!("vartaloop session: socket closed with {} queued; reconnecting", inflight.len());
                        }
                    }
                    Some(Ok(_)) => {}
                }
            }
            _ = tick.tick() => {
                if inflight.iter().any(|sp| sp.out.is_closed()) {
                    cancel(&mut ws, &mut inflight, &stats).await;
                    want_connect = true;
                } else if inflight.is_empty() && last_traffic.elapsed() > Duration::from_secs(15) {
                    if let Some(s) = ws.as_mut() {
                        if s.send(Message::Ping(Vec::new().into())).await.is_err() {
                            ws = None;
                        }
                    }
                    last_traffic = Instant::now();
                }
            }
        }
    }
    if let Some(mut s) = ws {
        let _ = s.close(None).await;
    }
}

/// Barge-in: closing the socket stops the utterance in flight within a frame and
/// drops the queued ones; their receivers just see the end.
async fn cancel(
    ws: &mut Option<Ws>,
    inflight: &mut std::collections::VecDeque<Speak>,
    stats: &std::sync::Arc<std::sync::Mutex<VartaloopSessionStats>>,
) {
    if let Some(mut s) = ws.take() {
        let _ = s.close(None).await;
    }
    if !inflight.is_empty() {
        stats.lock().unwrap().cancels += 1;
        log::info!("vartaloop session: cancelled {} utterance(s)", inflight.len());
    }
    inflight.clear();
}

#[async_trait]
impl TtsSynthesizer for VartaloopSession {
    fn name(&self) -> &'static str {
        "vartaloop"
    }

    fn model(&self) -> String {
        format!("vartaloop/{}", self.config.voice)
    }

    fn supports(&self, lang: &str) -> bool {
        let l = lang.to_ascii_lowercase();
        l.starts_with("hi") || l.starts_with("en")
    }

    fn streams(&self) -> bool {
        true
    }

    async fn synthesize(&self, text: &str, lang: &str, voice: &str, pace: f32, sample_rate: u32) -> Result<Pcm> {
        let mut s = self.synthesize_streaming(text, lang, voice, pace, sample_rate).await?;
        let mut out = Vec::new();
        while let Some(c) = s.chunks.recv().await {
            out.extend_from_slice(&c?);
        }
        Ok(Pcm { samples: Bytes::from(out), rate: s.rate, channels: 1 })
    }

    async fn synthesize_streaming(&self, text: &str, _lang: &str, voice: &str, _pace: f32, _sample_rate: u32) -> Result<PcmChunks> {
        let (tx, rx) = mpsc::channel(256);
        let request = request_json(&self.config, text, voice);
        self.tx
            .send(Speak { request, out: tx, got_audio: false, busy_retries: 0 })
            .map_err(|_| PipecatError::pipeline("Vartaloop session closed"))?;
        Ok(PcmChunks { rate: self.config.sample_rate, channels: 1, chunks: rx })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_shape() {
        let t = VartaloopTts::new(VartaloopTtsConfig { api_key: "k".into(), ..Default::default() }).unwrap();
        let r = t.request("नमस्ते", "");
        assert_eq!(r["text"], "नमस्ते");
        assert_eq!(r["voice"], "saanvi");
        assert_eq!(r["format"], "pcm16");
        assert_eq!(r["sample_rate"], 24000);
        assert_eq!(r["profile"], "telephony");
        assert!(r["request_id"].as_str().unwrap().starts_with("rv-"));
        assert_eq!(t.request("x", "sahil")["voice"], "sahil");
        assert!(VartaloopTts::new(VartaloopTtsConfig::default()).is_err());
    }

    #[test]
    fn events() {
        assert_eq!(classify(r#"{"type":"end","request_id":"a"}"#), Event::End);
        assert_eq!(classify(r#"{"type":"error","status":503,"retry_after":2}"#), Event::Busy { retry_after_s: 2.0 });
        assert!(matches!(classify(r#"{"type":"error","status":401,"message":"bad key"}"#), Event::Fatal(_)));
        assert_eq!(classify(r#"{"type":"first_audio_ms","value":180}"#), Event::Other);
        assert_eq!(classify("garbage"), Event::Other);
    }
}
