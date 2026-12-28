//! End-to-end simulator for `plivo_voice_server`, with a fake Plivo and fake cloud APIs.
//!
//! What is real: the server binary and everything in its pipeline — Plivo signature checks, the Plivo
//! serializer, Silero VAD on the caller audio, the STT core's turn gate with the Plivo STT provider's
//! wire protocol, the OpenAI-compatible LLM handler (streaming SSE parse, context), the [END] marker
//! handling, SynthTtsHandler, Pocket TTS (real model, through bridge/pocket_bridge.py), barge-in and
//! hang-up.
//!
//! What is faked, and why: the phone leg (no number is touched), Plivo's STT API and Gemini. This
//! session may not put real API keys into commands, so instead of calling them:
//!   - a fake Plivo-STT WebSocket speaks the documented protocol (interims while audio flows; on
//!     `Finalize` a `Results` with `from_finalize: true` carrying the line the caller is saying),
//!   - a fake OpenAI-compatible `/chat/completions` streams scripted Hinglish replies over SSE,
//!     splitting `[END]` across chunks, and records every request so the context can be checked.
//! The fake Plivo media leg signs requests with its own HMAC code (not the server's), streams the
//! caller's recorded voice as 20 ms mu-law frames in real time, plays `playAudio` on a real-time clock
//! and honours `clearAudio`, as Plivo does.
//!
//! Also faked: Plivo's REST API (Call create for outbound, Call delete for hang-up), as a local server
//! that records every request and answers like Plivo ("call fired" + request_uuid).
//!
//!   target/debug/plivo_sim [inbound|max_duration|silence|filler|outbound|outbound_blocked ...]
//!   (needs bridge/.venv with pocket-tts)
//!
//! Leaves artifacts/sim-<time>/: <scenario>.wav (left caller, right agent as heard), server and bridge
//! logs, the server's call record, and summary.json with every check.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine;
use futures::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use rustvani::audio_process::resamplers::{ResamplerQuality, StreamResampler};
use rustvani::axum::{self, extract::State, response::IntoResponse, routing::post, Router};
use rustvani::serializers::g711::{linear_to_ulaw, ulaw_to_linear};
use serde_json::{json, Value};
use sha2::Sha256;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;

const PORT: u16 = 7393;
const BRIDGE_PORT: u16 = 7396;
const STT_PORT: u16 = 7397;
const LLM_PORT: u16 = 7398;
const PLIVO_API_PORT: u16 = 7399;
const VARTALOOP_PORT: u16 = 7400;
const TOKEN: &str = "sim-auth-token-not-a-real-plivo-token";
const CONTROL: &str = "sim-control-token";
const OUR_NUMBER: &str = "+912200000000";
const ALLOWED: &str = "+919800000002";
const GOAL: &str = "Tell Rahul that Adi will reach the cafe at 8 pm tonight, and ask if 8 pm works for him.";
const SHORT_GREETING: &str = "Namaste, main Adi ki AI assistant hoon. Call record ho sakti hai. Bataiye?";
/// The fake LLM's delay before its first streamed token (the filler scenario makes it slow).
static FIRST_TOKEN_MS: AtomicU64 = AtomicU64::new(350);

fn base() -> String {
    format!("http://127.0.0.1:{PORT}")
}

struct Line {
    key: &'static str,
    text: &'static str,
}

const LINES: &[Line] = &[
    Line { key: "rahul_hello", text: "Hello, main Rahul bol raha hoon, Adi ka dost. Adi se baat ho sakti hai kya?" },
    Line { key: "rahul_message", text: "Achha theek hai. Unko bolna ki kal shaam saat baje cricket match hai, aur mujhe call back kar lein." },
    Line { key: "rahul_bye", text: "Haan haan, bas itna hi. Thank you, bye!" },
    Line { key: "callee_hello", text: "Hello?" },
    Line { key: "callee_answer", text: "Haan, aath baje theek hai. Main pahunch jaunga." },
    Line { key: "callee_bye", text: "Okay, thank you. Bye." },
];

fn line(key: &str) -> &'static Line {
    LINES.iter().find(|l| l.key == key).unwrap()
}

// ---------------------------------------------------------------------------
// Plivo-style signing — written here from Plivo's docs, independently of the server's code
// ---------------------------------------------------------------------------

fn sign(url: &str, params: &[(&str, String)]) -> Vec<(String, String)> {
    let nonce = format!("{:x}", rand_u64());
    let mut s = url.to_string();
    if !params.is_empty() {
        let mut p = params.to_vec();
        p.sort_by(|a, b| a.0.cmp(b.0));
        s.push(if url.contains('?') { '.' } else { '?' });
        for (k, v) in p {
            s.push_str(k);
            s.push_str(&v);
        }
    }
    let mut mac = Hmac::<Sha256>::new_from_slice(TOKEN.as_bytes()).unwrap();
    mac.update(format!("{s}.{nonce}").as_bytes());
    let sig = base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes());
    vec![("X-Plivo-Signature-V3".into(), sig), ("X-Plivo-Signature-V3-Nonce".into(), nonce)]
}

fn rand_u64() -> u64 {
    uuid::Uuid::new_v4().as_u128() as u64
}

// ---------------------------------------------------------------------------
// Caller audio
// ---------------------------------------------------------------------------

fn wav_to_mulaw8k(path: &Path) -> Vec<u8> {
    let mut r = hound::WavReader::open(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    let spec = r.spec();
    let ch = spec.channels as usize;
    let raw: Vec<i16> = r.samples::<i16>().map(|s| s.unwrap()).collect();
    let mono: Vec<f32> = raw.chunks(ch).map(|c| c.iter().map(|x| *x as f32).sum::<f32>() / ch as f32 / 32768.0).collect();
    // Phone networks level voices (AGC); bring a quiet recording up to a normal level.
    let rms = (mono.iter().map(|x| x * x).sum::<f32>() / mono.len().max(1) as f32).sqrt();
    let peak = mono.iter().fold(0f32, |m, x| m.max(x.abs()));
    let gain = if rms > 0.0 && rms < 0.08 { (0.12 / rms).min(0.95 / peak.max(1e-6)) } else { 1.0 };
    let mono: Vec<f32> = mono.iter().map(|x| x * gain).collect();
    let pcm8k = if spec.sample_rate == 8000 {
        mono
    } else {
        let mut rs = StreamResampler::new(spec.sample_rate, 8000, ResamplerQuality::High);
        let mut v = rs.process(&mono);
        v.extend(rs.flush());
        v
    };
    pcm8k.iter().map(|x| linear_to_ulaw((x.clamp(-1.0, 1.0) * 32767.0) as i16)).collect()
}

/// A quiet phone line, not digital silence.
fn noise_frame(seed: &mut u64) -> Vec<u8> {
    (0..160)
        .map(|_| {
            *seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            let v = ((*seed >> 33) as i64 % 81) as i16 - 40;
            linear_to_ulaw(v)
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Fake Plivo STT (documented protocol) — answers with the line the caller is currently saying
// ---------------------------------------------------------------------------

#[derive(Default)]
struct SttState {
    current: Option<&'static str>,
    returned: bool,
    handshakes: Vec<String>,
    finalizes: usize,
    keepalives: usize,
    audio_bytes: usize,
}

async fn fake_stt(state: Arc<Mutex<SttState>>) {
    let listener = TcpListener::bind(("127.0.0.1", STT_PORT)).await.unwrap();
    loop {
        let Ok((tcp, _)) = listener.accept().await else { continue };
        let state = state.clone();
        tokio::spawn(async move {
            let st = state.clone();
            let cb = move |req: &tokio_tungstenite::tungstenite::handshake::server::Request,
                           resp: tokio_tungstenite::tungstenite::handshake::server::Response| {
                let auth = req.headers().get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
                st.lock().unwrap().handshakes.push(format!("{} auth={}", req.uri(), if auth.starts_with("Basic ") { "Basic …" } else { "MISSING" }));
                Ok(resp)
            };
            let Ok(ws) = tokio_tungstenite::accept_hdr_async(tcp, cb).await else { return };
            let (mut tx, mut rx) = ws.split();
            let mut since_partial = 0usize;
            while let Some(Ok(msg)) = rx.next().await {
                match msg {
                    Message::Binary(b) => {
                        let partial = {
                            let mut s = state.lock().unwrap();
                            s.audio_bytes += b.len();
                            since_partial += b.len();
                            // linear16 at 8 kHz: 16,000 B/s → an interim every ~0.5 s
                            if since_partial >= 8000 {
                                since_partial = 0;
                                s.current.filter(|_| !s.returned).map(|t| t.split(' ').take(4).collect::<Vec<_>>().join(" "))
                            } else {
                                None
                            }
                        };
                        if let Some(p) = partial {
                            let m = json!({"type":"Results","is_final":false,"speech_final":false,"from_finalize":false,"start":0.0,"duration":0.5,
                                "channel":{"alternatives":[{"transcript":p,"confidence":0.8,"languages":["hi","en"]}]}});
                            let _ = tx.send(Message::Text(m.to_string().into())).await;
                        }
                    }
                    Message::Text(t) => {
                        let v: Value = serde_json::from_str(t.as_str()).unwrap_or(Value::Null);
                        match v["type"].as_str() {
                            Some("Finalize") => {
                                let text = {
                                    let mut s = state.lock().unwrap();
                                    s.finalizes += 1;
                                    match (s.current, s.returned) {
                                        (Some(t), false) => {
                                            s.returned = true;
                                            t.to_string()
                                        }
                                        _ => String::new(),
                                    }
                                };
                                tokio::time::sleep(Duration::from_millis(150)).await; // a realistic finalize turnaround
                                let m = json!({"type":"Results","is_final":true,"speech_final":true,"from_finalize":true,"start":0.0,"duration":1.0,
                                    "channel":{"alternatives":[{"transcript":text,"confidence":0.93,"languages":["hi","en"]}]}});
                                let _ = tx.send(Message::Text(m.to_string().into())).await;
                            }
                            Some("KeepAlive") => state.lock().unwrap().keepalives += 1,
                            Some("CloseStream") => {
                                let _ = tx.send(Message::Text(json!({"type":"Metadata","request_id":"sim","duration":0.0}).to_string().into())).await;
                                let _ = tx.close().await;
                                return;
                            }
                            _ => {}
                        }
                    }
                    Message::Close(_) => return,
                    _ => {}
                }
            }
        });
    }
}

// ---------------------------------------------------------------------------
// Fake Vartaloop TTS WebSocket (documented protocol: many utterances per socket, served
// in order; closing the socket stops synthesis). Audio is a voice-like tone, 70 ms per
// character, made at 2x real time in 40 ms frames. Injected trouble, to test smooth playout:
// the first utterance ever stalls 100 ms after its first frame (longer than one frame, under
// the prebuffer), and every second utterance stalls 150 ms one second in.
// ---------------------------------------------------------------------------

#[derive(Default)]
struct VtState {
    connections: usize,
    utterances: usize,
    /// Utterances that arrived while an earlier one on the same socket was still being made.
    queued_while_streaming: usize,
    closed_mid_utterance: usize,
    texts: Vec<String>,
}

async fn fake_vartaloop(state: Arc<Mutex<VtState>>) {
    let listener = TcpListener::bind(("127.0.0.1", VARTALOOP_PORT)).await.unwrap();
    loop {
        let Ok((tcp, _)) = listener.accept().await else { continue };
        let state = state.clone();
        tokio::spawn(async move {
            let Ok(ws) = tokio_tungstenite::accept_async(tcp).await else { return };
            state.lock().unwrap().connections += 1;
            let (mut tx, mut rx) = ws.split();
            let (job_tx, mut job_rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
            let busy = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let reader = {
                let state = state.clone();
                let busy = busy.clone();
                tokio::spawn(async move {
                    while let Some(Ok(m)) = rx.next().await {
                        if let Message::Text(t) = m {
                            let v: Value = serde_json::from_str(t.as_str()).unwrap_or(Value::Null);
                            {
                                let mut s = state.lock().unwrap();
                                s.utterances += 1;
                                s.texts.push(v["text"].as_str().unwrap_or("").to_string());
                                if busy.load(Ordering::SeqCst) {
                                    s.queued_while_streaming += 1;
                                }
                            }
                            busy.store(true, Ordering::SeqCst);
                            let _ = job_tx.send(v);
                        }
                    }
                })
            };
            while let Some(v) = job_rx.recv().await {
                let n = { state.lock().unwrap().utterances };
                let rate = v["sample_rate"].as_u64().unwrap_or(24000) as usize;
                let rid = v["request_id"].clone();
                let text = v["text"].as_str().unwrap_or("").to_string();
                let secs = (text.chars().count() as f64 * 0.07).max(0.4);
                let total = (secs * rate as f64) as usize;
                let frame = rate * 40 / 1000;
                let _ = tx.send(Message::Text(json!({"type":"start","request_id":rid}).to_string().into())).await;
                tokio::time::sleep(Duration::from_millis(50)).await;
                let mut i = 0usize;
                let mut k = 0usize;
                let mut ok = true;
                while i < total {
                    let len = frame.min(total - i);
                    let pcm: Vec<u8> = (i..i + len)
                        .flat_map(|j| {
                            let t = j as f64 / rate as f64;
                            let env = (t * 3.0 * std::f64::consts::PI).sin().abs() * 0.8 + 0.2;
                            let v = env * (0.25 * (2.0 * std::f64::consts::PI * 180.0 * t).sin() + 0.1 * (2.0 * std::f64::consts::PI * 720.0 * t).sin());
                            ((v * 32767.0 * 0.6) as i16).to_le_bytes()
                        })
                        .collect();
                    if tx.send(Message::Binary(pcm.into())).await.is_err() {
                        ok = false;
                        break;
                    }
                    k += 1;
                    i += len;
                    let stall = if n == 1 && k == 1 { 100 } else if n % 2 == 0 && k == 25 { 150 } else { 20 };
                    tokio::time::sleep(Duration::from_millis(stall)).await;
                }
                if !ok {
                    state.lock().unwrap().closed_mid_utterance += 1;
                    break;
                }
                let _ = tx.send(Message::Text(json!({"type":"end","request_id":rid,"audio_s":secs}).to_string().into())).await;
                if job_rx.is_empty() {
                    busy.store(false, Ordering::SeqCst);
                }
            }
            reader.abort();
        });
    }
}

// ---------------------------------------------------------------------------
// Fake OpenAI-compatible LLM — scripted replies, streamed like Gemini's endpoint
// ---------------------------------------------------------------------------

type LlmLog = Arc<Mutex<Vec<Value>>>;

fn reply_for(last_user: &str) -> &'static str {
    let u = last_user.to_lowercase();
    if u.contains("aath baje") {
        "Bahut badhiya. Main Adi ko bata dungi ki aath baje aapke liye theek hai. Shukriya!"
    } else if u.contains("bye") || u.contains("bas itna") {
        "Theek hai Rahul ji, main Adi ko bata dungi. Dhanyavaad, bye! [END]"
    } else if u.contains("match") || u.contains("call back") {
        "Ji bilkul. Main Adi ko bata dungi ki kal shaam saat baje cricket match hai aur aapko call back karna hai. Aur kuch kehna hai aapko, ya bas itna hi?"
    } else {
        "Namaste Rahul ji! Adi abhi phone nahi utha sakte. Aap mujhe message de dijiye, main unhe zaroor bata dungi."
    }
}

async fn fake_llm(State(log): State<LlmLog>, body: axum::body::Bytes) -> axum::response::Response {
    let req: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let last_user = req["messages"]
        .as_array()
        .and_then(|m| m.iter().rev().find(|x| x["role"] == "user"))
        .and_then(|x| x["content"].as_str())
        .unwrap_or("")
        .to_string();
    log.lock().unwrap().push(req.clone());
    if req["stream"] == false {
        // Non-streamed calls: the outbound opening and the after-call summary.
        let sys = req["messages"][0]["content"].as_str().unwrap_or("").to_lowercase();
        let content = if sys.contains("summarise") {
            json!({"summary": "Sim summary of the call.", "goal_achieved": true, "caller_name": "Rahul",
                   "message_for_owner": "Sim message for Adi.", "follow_up": ""}).to_string()
        } else if last_user.contains("opening line") {
            "Namaste, main Adi ki AI assistant bol rahi hoon, Adi ki taraf se call kar rahi hoon. Yeh call record ho sakti hai. Adi aaj raat aath baje cafe pahunchenge, kya aath baje aapke liye theek hai?".to_string()
        } else {
            "Theek hai.".to_string()
        };
        return axum::Json(json!({"id":"sim","object":"chat.completion","model":"sim",
            "choices":[{"index":0,"message":{"role":"assistant","content":content},"finish_reason":"stop"}]})).into_response();
    }
    let first_ms = FIRST_TOKEN_MS.load(Ordering::SeqCst);
    let reply = reply_for(&last_user);
    // Split into ~2-word pieces; make sure "[END]" is cut in two to exercise the marker filter.
    let mut pieces: Vec<String> = Vec::new();
    for w in reply.split_inclusive(' ').collect::<Vec<_>>().chunks(2) {
        let p: String = w.concat();
        if let Some(i) = p.find("[END]") {
            pieces.push(p[..i + 3].to_string());
            pieces.push(p[i + 3..].to_string());
        } else {
            pieces.push(p);
        }
    }
    let stream = futures::stream::unfold((pieces.into_iter(), 0usize), move |(mut it, n)| async move {
        tokio::time::sleep(Duration::from_millis(if n == 0 { first_ms } else { 40 })).await; // ~Gemini Flash first token
        match it.next() {
            Some(p) => {
                let chunk = json!({"id":"sim","object":"chat.completion.chunk","model":"sim",
                    "choices":[{"index":0,"delta":{"role":"assistant","content":p},"finish_reason":null}]});
                Some((Ok::<_, std::io::Error>(format!("data: {chunk}\n\n")), (it, n + 1)))
            }
            None if n < usize::MAX => {
                let end = json!({"id":"sim","object":"chat.completion.chunk","model":"sim","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]});
                Some((Ok(format!("data: {end}\n\ndata: [DONE]\n\n")), (it, usize::MAX)))
            }
            None => None,
        }
    });
    ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], axum::body::Body::from_stream(stream)).into_response()
}

// ---------------------------------------------------------------------------
// Fake Plivo REST API — records every request; Call create answers like Plivo
// ---------------------------------------------------------------------------

type PlivoLog = Arc<Mutex<Vec<Value>>>;

async fn fake_plivo_api(State(log): State<PlivoLog>, method: axum::http::Method, uri: axum::http::Uri, headers: axum::http::HeaderMap, body: axum::body::Bytes) -> axum::response::Response {
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("");
    let expected = format!("Basic {}", base64::engine::general_purpose::STANDARD.encode(format!("SIMTEST:{TOKEN}")));
    let json_body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let path = uri.path().to_string();
    let request_uuid = format!("sim-req-{:x}", rand_u64() & 0xffffff);
    log.lock().unwrap().push(json!({"method": method.as_str(), "path": path, "basic_auth_ok": auth == expected,
        "content_type": headers.get("content-type").and_then(|v| v.to_str().ok()).unwrap_or(""), "body": json_body, "request_uuid": request_uuid}));
    if method == axum::http::Method::POST && path == "/v1/Account/SIMTEST/Call/" {
        (axum::http::StatusCode::CREATED, axum::Json(json!({"api_id": "sim-api", "message": "call fired", "request_uuid": request_uuid}))).into_response()
    } else if method == axum::http::Method::DELETE {
        axum::http::StatusCode::NO_CONTENT.into_response()
    } else {
        axum::http::StatusCode::NOT_FOUND.into_response()
    }
}

fn plivo_calls(log: &PlivoLog) -> Vec<Value> {
    log.lock().unwrap().iter().filter(|r| r["method"] == "POST").cloned().collect()
}

// ---------------------------------------------------------------------------
// The fake Plivo media leg
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Leg {
    queue: Vec<u8>,
    caller: Vec<u8>,
    agent: Vec<u8>,
    t0: Option<Instant>,
    last_agent_audio: f64,
    agent_started_at: Option<f64>,
    speech_end: Option<f64>,
    last_talk_end: f64,
    closed: bool,
    events: Vec<Value>,
    latency: Vec<Value>,
    play_messages: usize,
    bad_messages: Vec<String>,
    /// When the agent's audio ran out (to measure holes when more arrives).
    dry_since: Option<f64>,
    playback_gaps_ms: Vec<u64>,
}

impl Leg {
    fn now(&self) -> f64 {
        self.t0.map(|t| t.elapsed().as_secs_f64()).unwrap_or(0.0)
    }
}

type Ws = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn run_leg(ws_url: &str, steps: &[(&str, &str, f64)], stt: Arc<Mutex<SttState>>, caller_dir: &Path) -> (Value, Vec<u8>, Vec<u8>) {
    let mut req = ws_url.into_client_request().unwrap();
    for (k, v) in sign(ws_url, &[]) {
        req.headers_mut().insert(rustvani::axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(), v.parse().unwrap());
    }
    let (ws, _): (Ws, _) = tokio_tungstenite::connect_async(req).await.expect("signed WebSocket refused");
    let (mut tx, mut rx) = ws.split();
    let stream_id = format!("sim-stream-{:x}", rand_u64() & 0xffff);
    let leg = Arc::new(Mutex::new(Leg { t0: Some(Instant::now()), ..Default::default() }));
    let start = json!({"event":"start","sequenceNumber":0,"start":{"callId":"sim-call-1","streamId":stream_id,"accountId":"SIMTEST",
        "tracks":["inbound"],"mediaFormat":{"encoding":"audio/x-mulaw","sampleRate":8000}},"extra_headers":""});
    tx.send(Message::Text(start.to_string().into())).await.unwrap();

    let (out_tx, mut out_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let reader = {
        let leg = leg.clone();
        let out_tx = out_tx.clone();
        let stream_id = stream_id.clone();
        tokio::spawn(async move {
            while let Some(Ok(msg)) = rx.next().await {
                let Message::Text(t) = msg else { continue };
                let m: Value = serde_json::from_str(t.as_str()).unwrap_or(Value::Null);
                let mut l = leg.lock().unwrap();
                match m["event"].as_str() {
                    Some("playAudio") => {
                        if m["media"]["contentType"] != "audio/x-mulaw" || m["media"]["sampleRate"] != 8000 {
                            l.bad_messages.push(t.to_string());
                        }
                        l.play_messages += 1;
                        if let Some(d) = l.dry_since.take() {
                            let gap = l.now() - d;
                            if (0.04..=1.5).contains(&gap) {
                                l.playback_gaps_ms.push((gap * 1000.0).round() as u64);
                            }
                        }
                        if l.queue.is_empty() && l.agent_started_at.is_none() {
                            let now = l.now();
                            l.agent_started_at = Some(now);
                            if let Some(se) = l.speech_end.take() {
                                l.latency.push(json!({"caller_stopped_at": (se * 100.0).round() / 100.0, "agent_audio_at": (now * 100.0).round() / 100.0, "latency_ms": ((now - se) * 1000.0).round()}));
                            }
                        }
                        let b = base64::engine::general_purpose::STANDARD.decode(m["media"]["payload"].as_str().unwrap_or("")).unwrap_or_default();
                        l.queue.extend_from_slice(&b);
                    }
                    Some("clearAudio") => {
                        if m["streamId"] != stream_id.as_str() {
                            l.bad_messages.push(t.to_string());
                        }
                        let now = l.now();
                        let dropped = l.queue.len() as f64 / 8000.0;
                        l.events.push(json!({"t": (now * 100.0).round() / 100.0, "event": "clearAudio", "dropped_s": (dropped * 100.0).round() / 100.0}));
                        l.queue.clear();
                        l.agent_started_at = None;
                        l.dry_since = None;
                        let _ = out_tx.send(json!({"event":"clearedAudio","sequenceNumber":0,"streamId":stream_id}).to_string());
                    }
                    _ => l.bad_messages.push(t.to_string()),
                }
            }
            let mut l = leg.lock().unwrap();
            l.closed = true;
            let now = l.now();
            l.events.push(json!({"t": (now * 100.0).round() / 100.0, "event": "server_closed_socket"}));
        })
    };

    let mut seq: u64 = 1;
    let t_start = Instant::now();
    let mut seed = 1u64;

    // One 20 ms tick: send the caller's frame, play 20 ms of the agent.
    macro_rules! tick {
        ($frame:expr) => {{
            let frame: Vec<u8> = $frame;
            {
                let mut l = leg.lock().unwrap();
                let n = l.queue.len().min(160);
                let out: Vec<u8> = l.queue.drain(..n).collect();
                if !out.is_empty() {
                    l.last_agent_audio = l.now();
                }
                if l.queue.is_empty() {
                    l.agent_started_at = None;
                    if !out.is_empty() {
                        // ran dry inside this tick: the hole starts at the end of what played
                        l.dry_since = Some(l.now() - (160 - out.len()) as f64 / 8000.0);
                    }
                }
                l.agent.extend_from_slice(&out);
                l.agent.extend(std::iter::repeat(0xFFu8).take(160 - out.len()));
                l.caller.extend_from_slice(&frame);
            }
            while let Ok(m) = out_rx.try_recv() {
                let _ = tx.send(Message::Text(m.into())).await;
            }
            let closed = leg.lock().unwrap().closed;
            if !closed {
                let m = json!({"event":"media","sequenceNumber":seq,"streamId":stream_id,"media":{"track":"inbound",
                    "timestamp": format!("{}", seq * 20),"chunk":seq,"payload":base64::engine::general_purpose::STANDARD.encode(&frame)},"extra_headers":""});
                if tx.send(Message::Text(m.to_string().into())).await.is_err() {
                    leg.lock().unwrap().closed = true;
                }
            }
            seq += 1;
            let target = t_start + Duration::from_millis(20 * seq);
            tokio::time::sleep_until(target.into()).await;
        }};
    }

    for &(kind, key, arg) in steps {
        if leg.lock().unwrap().closed {
            break;
        }
        match kind {
            "say" | "barge" | "say_now" => {
                let deadline = Instant::now() + Duration::from_secs(45);
                if kind == "say_now" {
                    // Speak at once (a callee picking up and saying "Hello?").
                    for _ in 0..10 {
                        tick!(noise_frame(&mut seed));
                    }
                } else if kind == "say" {
                    // A polite caller: wait until the agent has spoken since the caller last did and finished.
                    while Instant::now() < deadline {
                        let done = {
                            let l = leg.lock().unwrap();
                            l.closed || (l.last_agent_audio > l.last_talk_end && l.queue.is_empty() && l.now() - l.last_agent_audio > 0.4)
                        };
                        if done {
                            break;
                        }
                        tick!(noise_frame(&mut seed));
                    }
                    for _ in 0..15 {
                        tick!(noise_frame(&mut seed));
                    }
                } else {
                    let heard_before = leg.lock().unwrap().last_agent_audio;
                    while Instant::now() < deadline {
                        let go = {
                            let l = leg.lock().unwrap();
                            l.closed || matches!(l.agent_started_at, Some(s) if l.last_agent_audio > heard_before && l.now() - s >= arg)
                        };
                        if go {
                            break;
                        }
                        tick!(noise_frame(&mut seed));
                    }
                    let mut l = leg.lock().unwrap();
                    let (now, q) = (l.now(), l.queue.len() as f64 / 8000.0);
                    l.events.push(json!({"t": (now * 100.0).round() / 100.0, "event": "barge_in_start", "agent_audio_still_queued_s": (q * 100.0).round() / 100.0}));
                }
                let ln = line(key);
                {
                    let mut s = stt.lock().unwrap();
                    s.current = Some(ln.text);
                    s.returned = false;
                }
                let audio = wav_to_mulaw8k(&caller_dir.join(format!("{key}.wav")));
                {
                    let mut l = leg.lock().unwrap();
                    let now = l.now();
                    l.events.push(json!({"t": (now * 100.0).round() / 100.0, "event": "caller_says", "text": ln.text}));
                }
                for f in audio.chunks(160).filter(|c| c.len() == 160) {
                    if leg.lock().unwrap().closed {
                        break;
                    }
                    tick!(f.to_vec());
                }
                let mut l = leg.lock().unwrap();
                let now = l.now();
                l.speech_end = Some(now);
                l.last_talk_end = now;
            }
            "blip" | "noise" => {
                // While the agent talks (arg s into its audio): a lone short "haan" (a 0.35 s
                // slice of real speech) or a 0.5 s burst of loud line noise. Neither should cut it.
                let deadline = Instant::now() + Duration::from_secs(30);
                let heard_before = leg.lock().unwrap().last_agent_audio;
                while Instant::now() < deadline {
                    let go = {
                        let l = leg.lock().unwrap();
                        l.closed || matches!(l.agent_started_at, Some(s) if l.last_agent_audio > heard_before && l.now() - s >= arg)
                    };
                    if go {
                        break;
                    }
                    tick!(noise_frame(&mut seed));
                }
                let frames: Vec<Vec<u8>> = if kind == "blip" {
                    {
                        let mut s = stt.lock().unwrap();
                        s.current = Some("Haan.");
                        s.returned = false;
                    }
                    let audio = wav_to_mulaw8k(&caller_dir.join(format!("{key}.wav")));
                    let (a, b) = (3200usize.min(audio.len()), (3200 + 2800).min(audio.len()));
                    audio[a..b].chunks(160).filter(|c| c.len() == 160).map(|c| c.to_vec()).collect()
                } else {
                    (0..25)
                        .map(|_| {
                            (0..160)
                                .map(|_| {
                                    seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                                    linear_to_ulaw((((seed >> 33) % 16001) as i64 - 8000) as i16)
                                })
                                .collect()
                        })
                        .collect()
                };
                {
                    let mut l = leg.lock().unwrap();
                    let now = l.now();
                    let q = l.queue.len() as f64 / 8000.0;
                    l.events.push(json!({"t": (now * 100.0).round() / 100.0, "event": if kind == "blip" { "caller_blip" } else { "line_noise" }, "agent_audio_queued_s": (q * 100.0).round() / 100.0}));
                }
                for f in frames {
                    tick!(f);
                }
                for _ in 0..40 {
                    tick!(noise_frame(&mut seed));
                }
            }
            "silent" => {
                let until = Instant::now() + Duration::from_secs_f64(arg);
                while Instant::now() < until && !leg.lock().unwrap().closed {
                    tick!(noise_frame(&mut seed));
                }
            }
            _ => unreachable!(),
        }
    }
    // After the script: wait for the agent to hang up, up to 60 s.
    let until = Instant::now() + Duration::from_secs(60);
    while Instant::now() < until && !leg.lock().unwrap().closed {
        tick!(noise_frame(&mut seed));
    }
    reader.abort();
    let l = leg.lock().unwrap();
    let n = l.caller.len().min(l.agent.len());
    let summary = json!({
        "hung_up_by_server": l.closed,
        "duration_s": (n as f64 / 800.0).round() / 10.0,
        "play_audio_messages": l.play_messages,
        "unexpected_messages": l.bad_messages,
        "turn_latency": l.latency,
        "playback_gaps_ms": l.playback_gaps_ms,
        "events": l.events,
    });
    (summary, l.caller[..n].to_vec(), l.agent[..n].to_vec())
}

fn write_stereo(path: &Path, left: &[u8], right: &[u8]) {
    let spec = hound::WavSpec { channels: 2, sample_rate: 8000, bits_per_sample: 16, sample_format: hound::SampleFormat::Int };
    let mut w = hound::WavWriter::create(path, spec).unwrap();
    for (a, b) in left.iter().zip(right) {
        w.write_sample(ulaw_to_linear(*a)).unwrap();
        w.write_sample(ulaw_to_linear(*b)).unwrap();
    }
    w.finalize().unwrap();
}

// ---------------------------------------------------------------------------
// Scenarios
// ---------------------------------------------------------------------------

struct Kill(Child);
impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn wait_http(url: &str, secs: u64) -> bool {
    let c = reqwest::Client::new();
    let until = Instant::now() + Duration::from_secs(secs);
    while Instant::now() < until {
        if let Ok(r) = c.get(url).timeout(Duration::from_secs(2)).send().await {
            if r.status().is_success() {
                return true;
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    false
}

struct Fakes {
    vt: Arc<Mutex<VtState>>,
    stt: Arc<Mutex<SttState>>,
    llm: LlmLog,
    plivo: PlivoLog,
}

fn server_bin(root: &Path) -> PathBuf {
    // SERVER_BIN overrides; the release build is preferred when present.
    std::env::var("SERVER_BIN").map(PathBuf::from).unwrap_or_else(|_| {
        let rel = root.join("target/release/plivo_voice_server");
        if rel.exists() { rel } else { root.join("target/debug/plivo_voice_server") }
    })
}

/// Starts the server against the fakes; returns it, its pid and its calls dir.
async fn start_server(tag: &str, out: &Path, root: &Path, env_over: &[(&str, String)]) -> (Kill, u32, PathBuf) {
    let calls_dir = out.join("calls").join(tag);
    let log = std::fs::File::create(out.join(format!("{tag}.server.log"))).unwrap();
    let mut cmd = Command::new(server_bin(root));
    cmd.current_dir(root)
        .env("PORT", PORT.to_string())
        .env("HOST", "127.0.0.1")
        .env("PUBLIC_BASE_URL", base())
        .env("PLIVO_AUTH_ID", "SIMTEST")
        .env("PLIVO_AUTH_TOKEN", TOKEN)
        .env("PLIVO_API_BASE", format!("http://127.0.0.1:{PLIVO_API_PORT}"))
        .env("PLIVO_STT_BASE", format!("ws://127.0.0.1:{STT_PORT}"))
        .env("PLIVO_NUMBER", OUR_NUMBER)
        .env("CONTROL_TOKEN", CONTROL)
        .env("OUTBOUND_ALLOWLIST", ALLOWED)
        .env("OUTBOUND_HOURS", "00:00-24:00")
        .env("LLM_BASE_URL", format!("http://127.0.0.1:{LLM_PORT}"))
        .env("GEMINI_API_KEY", "sim-not-a-key")
        .env("STT_PROVIDER", "plivo")
        .env("TTS_PROVIDER", "pocket")
        .env("POCKET_URL", format!("http://127.0.0.1:{BRIDGE_PORT}"))
        .env("CALLS_DIR", &calls_dir)
        .env("VERIFY_SIGNATURES", "true")
        .env("RUST_LOG", "info")
        .stdout(log.try_clone().unwrap())
        .stderr(log);
    for (k, v) in env_over {
        cmd.env(k, v);
    }
    let srv = Kill(cmd.spawn().expect("start plivo_voice_server"));
    let pid = srv.0.id();
    assert!(wait_http(&format!("{}/health", base()), 60).await, "server did not start");
    (srv, pid, calls_dir)
}

fn resources(pid: u32) -> Value {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    let field = |k: &str| status.lines().find(|l| l.starts_with(k)).map(|l| l.split_whitespace().nth(1).unwrap_or("0").parse::<u64>().unwrap_or(0)).unwrap_or(0);
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let after_comm: Vec<&str> = stat.rsplit(')').next().unwrap_or("").split_whitespace().collect();
    let ticks = after_comm.get(11).and_then(|x| x.parse::<u64>().ok()).unwrap_or(0) + after_comm.get(12).and_then(|x| x.parse::<u64>().ok()).unwrap_or(0);
    json!({"peak_rss_mb": field("VmHWM:") as f64 / 1024.0, "rss_mb_at_end": field("VmRSS:") as f64 / 1024.0,
        "cpu_seconds": ticks as f64 / 100.0, "threads": field("Threads:")})
}

async fn read_record(calls_dir: &Path) -> Value {
    for _ in 0..30 {
        if let Some(p) = std::fs::read_dir(calls_dir).ok().and_then(|d| d.filter_map(|e| e.ok()).map(|e| e.path()).find(|p| p.extension().is_some_and(|x| x == "json"))) {
            if let Ok(v) = serde_json::from_str::<Value>(&std::fs::read_to_string(p).unwrap_or_default()) {
                return v;
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Value::Null
}

async fn signed_post(c: &reqwest::Client, url: &str, form: &[(&str, String)]) -> reqwest::Response {
    let mut rb = c.post(url).form(form);
    for (k, v) in sign(url, form) {
        rb = rb.header(k, v);
    }
    rb.send().await.unwrap()
}

fn ws_url_of(xml: &str) -> String {
    xml.find("</Stream>").and_then(|end| xml[..end].rfind('>').map(|gt| xml[gt + 1..end].trim().to_string())).unwrap_or_default()
}

fn agent_lines(record: &Value) -> Vec<String> {
    record["transcript"].as_array().map(|t| t.iter().filter(|e| e["role"] == "agent").filter_map(|e| e["text"].as_str().map(String::from)).collect()).unwrap_or_default()
}

fn events_named<'a>(record: &'a Value, name: &str) -> Vec<&'a Value> {
    record["events"].as_array().map(|e| e.iter().filter(|x| x["event"] == name).collect()).unwrap_or_default()
}

fn streamed(llm: &LlmLog) -> Vec<Value> {
    llm.lock().unwrap().iter().filter(|r| r["stream"] != false).cloned().collect()
}

/// Inbound-style scenarios: inbound, max_duration, silence, filler.
async fn scenario(name: &str, out: &Path, root: &Path, caller_dir: &Path, f: &Fakes) -> Value {
    let (env_over, steps): (Vec<(&str, String)>, Vec<(&str, &str, f64)>) = match name {
        "inbound" => (vec![], vec![("say", "rahul_hello", 0.0), ("say", "rahul_message", 0.0), ("barge", "rahul_bye", 1.2)]),
        "max_duration" => (vec![("MAX_CALL_SECONDS", "25".into())], vec![("say", "rahul_hello", 0.0), ("silent", "", 120.0)]),
        "silence" => (vec![("SILENCE_PROMPT_SECONDS", "4".into()), ("SILENCE_PROMPTS_BEFORE_HANGUP", "2".into())], vec![("say", "rahul_hello", 0.0)]),
        "filler" => (vec![], vec![("say", "rahul_hello", 0.0), ("say", "rahul_bye", 0.0)]),
        // Barge-in gate (BARGE_IN=medium) and smooth playout, with the warm Vartaloop socket.
        "barge_gate" => (
            vec![
                ("TTS_PROVIDER", "vartaloop".into()),
                ("VARTALOOP_URL", format!("ws://127.0.0.1:{VARTALOOP_PORT}")),
                ("VARTALOOP_API_KEY", "sim-not-a-key".into()),
                ("TTS_VOICE", "hx_bela".into()),
                ("FILLER_AFTER_MS", "0".into()),
                ("BARGE_IN", "medium".into()),
            ],
            vec![("say", "rahul_hello", 0.0), ("blip", "rahul_hello", 1.0), ("noise", "", 0.0), ("barge", "rahul_bye", 0.4)],
        ),
        _ => panic!("unknown scenario {name}"),
    };
    *f.stt.lock().unwrap() = SttState::default();
    *f.vt.lock().unwrap() = VtState::default();
    f.llm.lock().unwrap().clear();
    f.plivo.lock().unwrap().clear();
    FIRST_TOKEN_MS.store(if name == "filler" { 2600 } else { 350 }, Ordering::SeqCst);
    let (_srv, srv_pid, calls_dir) = start_server(name, out, root, &env_over).await;
    let mut checks = BTreeMap::new();

    let c = reqwest::Client::new();
    let form: Vec<(&str, String)> = vec![
        ("CallUUID", "sim-call-uuid".into()),
        ("From", "+919800000001".into()),
        ("To", OUR_NUMBER.into()),
        ("Direction", "inbound".into()),
        ("CallStatus", "in-progress".into()),
    ];
    let answer_url = format!("{}/plivo/answer", base());
    if name == "inbound" {
        let unsigned = c.post(&answer_url).form(&form).send().await.unwrap().status().as_u16();
        checks.insert("unsigned_answer_rejected", json!(unsigned == 403));
        let mut bad = sign(&answer_url, &form);
        bad[0].1 = format!("AAAA{}", &bad[0].1[4..]);
        let mut rb = c.post(&answer_url).form(&form);
        for (k, v) in &bad {
            rb = rb.header(k, v);
        }
        checks.insert("bad_signature_rejected", json!(rb.send().await.unwrap().status().as_u16() == 403));
        let ev: Vec<(&str, String)> = vec![("CallUUID", "sim-call-uuid".into()), ("Event", "StartStream".into())];
        let st = signed_post(&c, &format!("{}/plivo/stream-status", base()), &ev).await.status().as_u16();
        checks.insert("signed_status_callback_ok", json!(st == 200));
    }
    let resp = signed_post(&c, &answer_url, &form).await;
    checks.insert("answer_status", json!(resp.status().as_u16()));
    let xml = resp.text().await.unwrap();
    let ws_url = ws_url_of(&xml);
    checks.insert(
        "xml_bidirectional_mulaw_keepalive",
        json!(xml.contains(r#"bidirectional="true""#) && xml.contains("audio/x-mulaw;rate=8000") && xml.contains(r#"keepCallAlive="true""#) && ws_url.starts_with("ws://")),
    );
    if name == "inbound" {
        let unsigned_ws = tokio_tungstenite::connect_async(ws_url.as_str()).await;
        checks.insert("unsigned_ws_rejected", json!(unsigned_ws.is_err()));
    }

    let (leg, caller, agent) = run_leg(&ws_url, &steps, f.stt.clone(), caller_dir).await;
    let server_resources = resources(srv_pid);
    write_stereo(&out.join(format!("{name}.wav")), &caller, &agent);
    let record = read_record(&calls_dir).await;
    let llm_reqs = streamed(&f.llm);
    let agent_texts = agent_lines(&record);
    checks.insert("end_marker_never_spoken", json!(agent_texts.iter().all(|t| !t.contains("[END") && !t.contains("END]"))));
    checks.insert("short_greeting_first", json!(agent_texts.first().map(|t| t == SHORT_GREETING).unwrap_or(false)));
    let fillers = events_named(&record, "filler");
    match name {
        "inbound" => {
            if let Some(first) = llm_reqs.first() {
                let msgs = first["messages"].as_array().cloned().unwrap_or_default();
                checks.insert("llm_got_system_prompt", json!(msgs.first().map(|m| m["role"] == "system").unwrap_or(false)));
                checks.insert("llm_context_has_greeting", json!(msgs.iter().any(|m| m["role"] == "assistant" && m["content"].as_str().unwrap_or("").contains("Namaste"))));
                checks.insert("llm_first_user_turn", json!(msgs.iter().rev().find(|m| m["role"] == "user").map(|m| m["content"].clone())));
                checks.insert("llm_reasoning_effort", first["reasoning_effort"].clone());
            }
            checks.insert("end_reason_agent_hangup", json!(record["end_reason"] == "agent_hangup"));
            checks.insert("hangup_via_plivo_rest", json!(f.plivo.lock().unwrap().iter().any(|r| r["method"] == "DELETE" && r["basic_auth_ok"] == true)));
            checks.insert("no_filler_when_llm_fast", json!(fillers.is_empty()));
        }
        "max_duration" => {
            checks.insert("end_reason_max_duration", json!(record["end_reason"] == "max_duration"));
            checks.insert("goodbye_spoken", json!(agent_texts.iter().any(|t| t.contains("samay khatam"))));
            checks.insert("ended_within_cap_plus_20s", json!(record["duration_s"].as_f64().unwrap_or(999.0) <= 25.0 + 21.0));
        }
        "silence" => {
            let prompts = agent_texts.iter().filter(|t| t.contains("Kya aap line par hain")).count();
            checks.insert("two_silence_prompts", json!(prompts == 2));
            checks.insert("silence_goodbye", json!(agent_texts.iter().any(|t| t.contains("line par koi nahi hai"))));
            checks.insert("end_reason_silence", json!(record["end_reason"] == "silence"));
            checks.insert("hung_up_by_server", json!(leg["hung_up_by_server"] == true));
            let ts: Vec<f64> = events_named(&record, "silence_prompt").iter().filter_map(|e| e["t"].as_f64()).collect();
            checks.insert("silence_prompt_times", json!(ts));
        }
        "filler" => {
            checks.insert("filler_played", json!(fillers.iter().any(|e| e["played"] == true)));
            checks.insert("filler_events", json!(fillers));
            // The LLM's first token takes 2.6 s; with the filler the caller hears something sooner.
            let first_lat = leg["turn_latency"][0]["latency_ms"].as_f64().unwrap_or(99999.0);
            checks.insert("first_audio_after_caller_ms", json!(first_lat));
            checks.insert("heard_something_before_llm_reply", json!(first_lat < 2600.0));
            checks.insert("filler_not_in_transcript", json!(agent_texts.iter().all(|t| !t.starts_with("Hmm") && t != "Ji." && t != "Achha.")));
            checks.insert("end_reason_agent_hangup", json!(record["end_reason"] == "agent_hangup"));
        }
        "barge_gate" => {
            let ev = leg["events"].as_array().cloned().unwrap_or_default();
            let t_of = |name: &str| ev.iter().find(|e| e["event"] == name).and_then(|e| e["t"].as_f64());
            let (blip, barge) = (t_of("caller_blip").unwrap_or(0.0), t_of("barge_in_start").unwrap_or(f64::MAX));
            let clears: Vec<f64> = ev.iter().filter(|e| e["event"] == "clearAudio").filter_map(|e| e["t"].as_f64()).collect();
            checks.insert("blip_and_noise_did_not_cut_agent", json!(blip > 0.0 && !clears.iter().any(|t| *t >= blip && *t < barge)));
            let cut_after = clears.iter().find(|t| **t >= barge).map(|t| ((t - barge) * 1000.0).round());
            checks.insert("real_interruption_cut_ms_after_speech_start", json!(cut_after));
            checks.insert("real_interruption_cut_within_900ms", json!(cut_after.is_some_and(|ms| ms <= 900.0)));
            checks.insert("llm_never_answered_lone_haan", json!(llm_reqs.iter().all(|r| r["messages"].as_array().and_then(|m| m.iter().rev().find(|x| x["role"] == "user")).and_then(|x| x["content"].as_str()).map(|t| t.trim() != "Haan.").unwrap_or(true))));
            checks.insert("server_logged_accepted_cut", json!(events_named(&record, "barge_in_accepted").iter().any(|e| e["cut_agent"] == true)));
            checks.insert("server_ignored_events", json!(events_named(&record, "barge_in_ignored")));
            checks.insert("server_accepted_events", json!(events_named(&record, "barge_in_accepted")));
            checks.insert("sim_playback_gaps_ms", leg["playback_gaps_ms"].clone());
            checks.insert("no_playback_gap_over_40ms", json!(leg["playback_gaps_ms"].as_array().map(|g| g.is_empty()).unwrap_or(false)));
            checks.insert("server_underruns_zero", json!(record["audio"]["underruns"] == 0));
            checks.insert("server_audio", record["audio"].clone());
            let vt = f.vt.lock().unwrap();
            let sess = &record["vartaloop_session"];
            let cancels = sess["cancels"].as_u64().unwrap_or(0) as usize;
            checks.insert("vartaloop_connections", json!(vt.connections));
            checks.insert("warm_socket_reused", json!(vt.connections >= 1 && vt.connections <= 1 + cancels && vt.utterances > vt.connections));
            checks.insert("next_sentence_queued_while_one_streamed", json!(vt.queued_while_streaming >= 1));
            checks.insert("vartaloop_session", sess.clone());
            checks.insert("turn_timing", json!(events_named(&record, "turn_timing")));
            checks.insert("end_reason_agent_hangup", json!(record["end_reason"] == "agent_hangup"));
        }
        _ => {}
    }
    checks.insert("summary_written", json!(record["outcome"]["summary"].as_str().is_some_and(|s| !s.is_empty())));
    let s = f.stt.lock().unwrap();
    json!({
        "scenario": name,
        "checks": checks,
        "sim": leg,
        "fake_stt": {"handshakes": s.handshakes, "finalize_messages": s.finalizes, "keepalives": s.keepalives, "audio_seconds_received": s.audio_bytes as f64 / 16000.0},
        "llm_requests": f.llm.lock().unwrap().len(),
        "server_resources": server_resources,
        "server_record": record,
    })
}

async fn post_call(c: &reqwest::Client, token: Option<&str>, body: Value) -> (u16, Value) {
    let mut rb = c.post(format!("{}/call", base())).json(&body).timeout(Duration::from_secs(60));
    if let Some(t) = token {
        rb = rb.header("x-control-token", t);
    }
    let r = rb.send().await.unwrap();
    let st = r.status().as_u16();
    (st, r.json().await.unwrap_or(Value::Null))
}

/// Outbound happy path: POST /call → the fake Plivo Call API → the callee picks up → the agent
/// speaks the opening, delivers the goal, ends the call; outcome saved.
async fn scenario_outbound(out: &Path, root: &Path, caller_dir: &Path, f: &Fakes) -> Value {
    let name = "outbound";
    *f.stt.lock().unwrap() = SttState::default();
    f.llm.lock().unwrap().clear();
    f.plivo.lock().unwrap().clear();
    FIRST_TOKEN_MS.store(350, Ordering::SeqCst);
    let (_srv, srv_pid, calls_dir) = start_server(name, out, root, &[]).await;
    let mut checks = BTreeMap::new();
    let c = reqwest::Client::new();

    let (st, res) = post_call(&c, Some(CONTROL), json!({"to": ALLOWED, "goal": GOAL, "info": "Cafe: Blue Tokai, Vijay Nagar."})).await;
    checks.insert("call_accepted", json!(st == 200));
    let sid = res["session"].as_str().unwrap_or("").to_string();
    let opening = res["opening"].as_str().unwrap_or("").to_string();
    checks.insert("opening_discloses_ai", json!(opening.contains("AI")));
    let reqs = plivo_calls(&f.plivo);
    let pr = reqs.first().cloned().unwrap_or(Value::Null);
    let b = &pr["body"];
    let answer_url = format!("{}/plivo/answer/{sid}", base());
    checks.insert("plivo_call_api_hit_once", json!(reqs.len() == 1));
    checks.insert("plivo_path_and_auth", json!(pr["path"] == "/v1/Account/SIMTEST/Call/" && pr["basic_auth_ok"] == true && pr["content_type"].as_str().unwrap_or("").starts_with("application/json")));
    checks.insert("plivo_from_to", json!(b["from"] == OUR_NUMBER.trim_start_matches('+') && b["to"] == ALLOWED.trim_start_matches('+')));
    checks.insert("plivo_answer_url", json!(b["answer_url"] == answer_url.as_str() && b["answer_method"] == "POST"));
    checks.insert("plivo_hangup_url", json!(b["hangup_url"] == format!("{}/plivo/hangup", base()).as_str()));
    checks.insert("plivo_limits", json!(b["time_limit"].as_u64().is_some() && b["ring_timeout"].as_u64().is_some()));
    checks.insert("plivo_request_body", b.clone());

    // Before pick-up: the session is pending; an unknown session id is rejected.
    let pend: Value = c.get(format!("{}/calls/{sid}", base())).header("x-control-token", CONTROL).send().await.unwrap().json().await.unwrap_or(Value::Null);
    checks.insert("status_pending_before_answer", json!(pend["status"] == "pending"));
    let form: Vec<(&str, String)> = vec![
        ("CallUUID", "sim-out-uuid".into()),
        ("RequestUUID", pr["request_uuid"].as_str().unwrap_or("").into()),
        ("From", OUR_NUMBER.trim_start_matches('+').into()),
        ("To", ALLOWED.trim_start_matches('+').into()),
        ("Direction", "outbound".into()),
        ("Event", "StartApp".into()),
    ];
    let bogus = signed_post(&c, &format!("{}/plivo/answer/0000000000000000", base()), &form).await.text().await.unwrap_or_default();
    checks.insert("unknown_session_rejected", json!(bogus.contains("Hangup")));
    let unsigned = c.post(&answer_url).form(&form).send().await.unwrap().status().as_u16();
    checks.insert("unsigned_outbound_answer_rejected", json!(unsigned == 403));
    let xml = signed_post(&c, &answer_url, &form).await.text().await.unwrap_or_default();
    let ws_url = ws_url_of(&xml);
    checks.insert("answer_xml_stream", json!(xml.contains(r#"bidirectional="true""#) && ws_url.ends_with(&format!("/plivo/ws/{sid}"))));

    // callee_bye.wav is not used: its speech is two ~0.1 s bursts, shorter than the VAD's 0.25 s
    // start window, so it never opens a turn (a real risk for very short replies; see PROGRESS.md).
    let steps = [("say_now", "callee_hello", 0.0), ("say", "callee_answer", 0.0), ("say", "rahul_bye", 0.0)];
    let (leg, caller, agent) = run_leg(&ws_url, &steps, f.stt.clone(), caller_dir).await;
    let server_resources = resources(srv_pid);
    write_stereo(&out.join(format!("{name}.wav")), &caller, &agent);
    let record = read_record(&calls_dir).await;
    let agent_texts = agent_lines(&record);
    checks.insert("first_agent_line_is_opening", json!(agent_texts.first().map(|t| *t == opening).unwrap_or(false)));
    checks.insert("callee_hello_not_answered_separately", json!(!events_named(&record, "caller_words_ignored").is_empty()));
    let llm_reqs = streamed(&f.llm);
    if let Some(first) = llm_reqs.first() {
        let msgs = first["messages"].as_array().cloned().unwrap_or_default();
        let sys = msgs.first().and_then(|m| m["content"].as_str()).unwrap_or("").to_string();
        checks.insert("llm_system_has_goal_and_number", json!(sys.contains(GOAL) && sys.contains(ALLOWED) && sys.contains("Blue Tokai")));
        checks.insert("llm_system_says_ai_not_human", json!(sys.contains("Never pretend to be human")));
        checks.insert("llm_context_has_opening", json!(msgs.iter().any(|m| m["role"] == "assistant" && m["content"].as_str().unwrap_or("").contains("AI assistant"))));
        let users: Vec<Value> = msgs.iter().filter(|m| m["role"] == "user").map(|m| m["content"].clone()).collect();
        checks.insert("llm_user_turns", json!(users));
        checks.insert("hello_not_in_llm_context", json!(!users.iter().any(|u| u.as_str().unwrap_or("").contains("Hello?"))));
    }
    checks.insert("agent_delivered_goal", json!(agent_texts.iter().any(|t| t.contains("aath baje"))));
    checks.insert("end_reason_agent_hangup", json!(record["end_reason"] == "agent_hangup"));
    checks.insert("record_direction_outbound", json!(record["direction"] == "outbound" && record["goal"] == GOAL && record["to"] == ALLOWED));
    checks.insert("summary_written", json!(record["outcome"]["summary"].as_str().is_some_and(|s| !s.is_empty()) && record["outcome"]["goal_achieved"] == true));
    checks.insert("hangup_via_plivo_rest", json!(f.plivo.lock().unwrap().iter().any(|r| r["method"] == "DELETE" && r["path"].as_str().unwrap_or("").contains("sim-out-uuid"))));
    checks.insert("end_marker_never_spoken", json!(agent_texts.iter().all(|t| !t.contains("[END") && !t.contains("END]"))));
    tokio::time::sleep(Duration::from_millis(500)).await;
    let done: Value = c.get(format!("{}/calls/{sid}", base())).header("x-control-token", CONTROL).send().await.unwrap().json().await.unwrap_or(Value::Null);
    checks.insert("status_done_after_call", json!(done["status"] == "done"));
    let no_tok = c.get(format!("{}/calls/{sid}", base())).send().await.unwrap().status().as_u16();
    checks.insert("status_needs_token", json!(no_tok == 401));
    json!({"scenario": name, "checks": checks, "sim": leg, "llm_requests": f.llm.lock().unwrap().len(), "server_resources": server_resources, "server_record": record})
}

/// Outbound refusals: token, number format, India-only, allowlist/confirm, persona, rate limit,
/// hours; and an unanswered call closed by Plivo's hangup callback.
async fn scenario_outbound_blocked(out: &Path, root: &Path, f: &Fakes) -> Value {
    let name = "outbound_blocked";
    f.llm.lock().unwrap().clear();
    f.plivo.lock().unwrap().clear();
    let mut checks = BTreeMap::new();
    let c = reqwest::Client::new();
    let ok = json!({"to": ALLOWED, "goal": GOAL});
    let first_sid;
    {
        let (_srv, _pid, _calls) = start_server(name, out, root, &[("OUTBOUND_MAX_PER_HOUR", "5".into())]).await;
        let (st, _) = post_call(&c, None, ok.clone()).await;
        checks.insert("no_token_401", json!(st == 401));
        let (st, _) = post_call(&c, Some("wrong-token"), ok.clone()).await;
        checks.insert("bad_token_401", json!(st == 401));
        let (st, _) = post_call(&c, Some(&CONTROL[..CONTROL.len() - 1]), ok.clone()).await;
        checks.insert("token_prefix_401", json!(st == 401));
        let (st, _) = post_call(&c, Some(CONTROL), json!({"to": "9800000002", "goal": GOAL})).await;
        checks.insert("not_e164_400", json!(st == 400));
        let (st, v) = post_call(&c, Some(CONTROL), json!({"to": "+14155550100", "goal": GOAL, "confirm": true})).await;
        checks.insert("non_india_400", json!(st == 400 && v["error"].as_str().unwrap_or("").contains("+91")));
        let (st, _) = post_call(&c, Some(CONTROL), json!({"to": ALLOWED, "goal": "  "})).await;
        checks.insert("empty_goal_400", json!(st == 400));
        let (st, _) = post_call(&c, Some(CONTROL), json!({"to": ALLOWED, "goal": GOAL, "persona": "../inbound"})).await;
        checks.insert("bad_persona_400", json!(st == 400));
        let (st, v) = post_call(&c, Some(CONTROL), json!({"to": "+919800000099", "goal": GOAL})).await;
        checks.insert("not_allowlisted_403", json!(st == 403 && v["error"].as_str().unwrap_or("").contains("confirm")));
        checks.insert("nothing_dialled_yet", json!(plivo_calls(&f.plivo).is_empty()));
        let (st, v) = post_call(&c, Some(CONTROL), json!({"to": "+919800000099", "goal": GOAL, "confirm": true})).await;
        checks.insert("not_allowlisted_with_confirm_200", json!(st == 200));
        first_sid = v["session"].as_str().unwrap_or("").to_string();
        let mut codes = Vec::new();
        for _ in 0..4 {
            codes.push(post_call(&c, Some(CONTROL), ok.clone()).await.0);
        }
        checks.insert("next_four_200", json!(codes.iter().all(|c| *c == 200)));
        let (st, _) = post_call(&c, Some(CONTROL), ok.clone()).await;
        checks.insert("sixth_in_hour_429", json!(st == 429));
        checks.insert("plivo_dialled_exactly_5", json!(plivo_calls(&f.plivo).len() == 5));
        // The first call is never answered: Plivo's hangup callback closes its session.
        let ru = plivo_calls(&f.plivo)[0]["request_uuid"].as_str().unwrap_or("").to_string();
        let form: Vec<(&str, String)> = vec![
            ("CallUUID", "sim-unanswered".into()),
            ("RequestUUID", ru),
            ("Event", "Hangup".into()),
            ("CallStatus", "no-answer".into()),
            ("HangupCauseName", "No Answer".into()),
            ("Direction", "outbound".into()),
        ];
        let st = signed_post(&c, &format!("{}/plivo/hangup", base()), &form).await.status().as_u16();
        let done: Value = c.get(format!("{}/calls/{first_sid}", base())).header("x-control-token", CONTROL).send().await.unwrap().json().await.unwrap_or(Value::Null);
        checks.insert("unanswered_closed_by_hangup_callback", json!(st == 200 && done["status"] == "done" && done["end_reason"] == "not_answered"));
    }
    {
        // A window that excludes the current local (IST) time.
        let now = chrono::Utc::now() + chrono::Duration::minutes(330);
        use chrono::Timelike;
        let h = now.hour();
        let window = format!("{:02}:00-{:02}:00", (h + 2) % 24, (h + 3) % 24);
        let (_srv, _pid, _calls) = start_server("outbound_hours", out, root, &[("OUTBOUND_HOURS", window.clone())]).await;
        let (st, v) = post_call(&c, Some(CONTROL), ok.clone()).await;
        checks.insert("outside_hours_403", json!(st == 403 && v["error"].as_str().unwrap_or("").contains("OUTBOUND_HOURS")));
        checks.insert("outside_hours_window_used", json!(window));
        checks.insert("still_exactly_5_dialled", json!(plivo_calls(&f.plivo).len() == 5));
    }
    json!({"scenario": name, "checks": checks})
}

#[tokio::main]
async fn main() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let caller_dir = root.parent().unwrap().join("voice-agent/sim/caller_audio");
    let names: Vec<String> = {
        let a: Vec<String> = std::env::args().skip(1).collect();
        if a.is_empty() {
            ["inbound", "max_duration", "silence", "filler", "outbound", "outbound_blocked", "barge_gate"].iter().map(|s| s.to_string()).collect()
        } else {
            a
        }
    };
    let out = root.join("artifacts").join(format!("sim-{}", chrono::Local::now().format("%Y%m%d-%H%M%S")));
    std::fs::create_dir_all(&out).unwrap();

    let fakes = Fakes { vt: Arc::new(Mutex::new(VtState::default())), stt: Arc::new(Mutex::new(SttState::default())), llm: Arc::new(Mutex::new(Vec::new())), plivo: Arc::new(Mutex::new(Vec::new())) };
    tokio::spawn(fake_stt(fakes.stt.clone()));
    tokio::spawn(fake_vartaloop(fakes.vt.clone()));
    let app = Router::new().route("/chat/completions", post(fake_llm)).with_state(fakes.llm.clone());
    let listener = TcpListener::bind(("127.0.0.1", LLM_PORT)).await.unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let papp = Router::new().fallback(fake_plivo_api).with_state(fakes.plivo.clone());
    let listener = TcpListener::bind(("127.0.0.1", PLIVO_API_PORT)).await.unwrap();
    tokio::spawn(async move { axum::serve(listener, papp).await.unwrap() });

    let blog = std::fs::File::create(out.join("pocket_bridge.log")).unwrap();
    let _bridge = Kill(
        Command::new(root.join("bridge/.venv/bin/python"))
            .args(["-I", root.join("bridge/pocket_bridge.py").to_str().unwrap(), "--port", &BRIDGE_PORT.to_string()])
            .stdout(blog.try_clone().unwrap())
            .stderr(blog)
            .stdin(Stdio::null())
            .spawn()
            .expect("start pocket bridge"),
    );
    let t = Instant::now();
    assert!(wait_http(&format!("http://127.0.0.1:{BRIDGE_PORT}/health"), 300).await, "pocket bridge did not start");
    println!("pocket bridge up after {:.1}s", t.elapsed().as_secs_f64());

    let mut results = Vec::new();
    let mut failed: Vec<String> = Vec::new();
    for n in &names {
        println!("== {n}");
        let r = match n.as_str() {
            "outbound" => scenario_outbound(&out, &root, &caller_dir, &fakes).await,
            "outbound_blocked" => scenario_outbound_blocked(&out, &root, &fakes).await,
            _ => scenario(n, &out, &root, &caller_dir, &fakes).await,
        };
        if let Some(c) = r["checks"].as_object() {
            for (k, v) in c {
                if *v == Value::Bool(false) {
                    failed.push(format!("{n}.{k}"));
                }
            }
        }
        println!("{}", serde_json::to_string(&json!({"checks": r["checks"], "end_reason": r["server_record"]["end_reason"],
            "hung_up_by_server": r["sim"]["hung_up_by_server"], "turn_latency": r["sim"]["turn_latency"], "server_resources": r["server_resources"],
            "sim_events": r["sim"]["events"], "server_events": r["server_record"]["events"], "outcome": r["server_record"]["outcome"]})).unwrap());
        if let Some(t) = r["server_record"]["transcript"].as_array() {
            for e in t {
                println!("   {:>6}s {:>6}: {}  {}", e["t"], e["role"].as_str().unwrap_or(""), e["text"].as_str().unwrap_or(""),
                    ["segment", "interrupted", "cut_off_by_caller", "ends_call"].iter().filter(|k| e[**k] == true).cloned().collect::<Vec<_>>().join(" "));
            }
        }
        results.push(r);
    }
    std::fs::write(out.join("summary.json"), serde_json::to_string_pretty(&json!({"failed_checks": failed, "scenarios": results})).unwrap()).unwrap();
    println!("FAILED CHECKS: {}", if failed.is_empty() { "none".to_string() } else { failed.join(", ") });
    println!("artifacts: {}", out.display());
}
