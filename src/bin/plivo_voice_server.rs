//! Plivo phone agent on rustvani: Plivo bidirectional audio stream → Silero VAD
//! → Plivo STT (mayna-v1) or Soniox → Gemini (OpenAI-compatible endpoint) →
//! Pocket TTS (local bridge) or Vartaloop → Plivo.
//!
//! Routes (same shapes as the Python agent in ../voice-agent, so the Plivo
//! Application and Cloudflare tunnel config can point at either):
//!   GET|POST /plivo/answer         answer URL: returns <Stream> XML (signed)
//!   GET|POST /plivo/hangup         hangup callback (signed), logged
//!   GET|POST /plivo/stream-status  stream status callback (signed), logged
//!   GET|POST /plivo/answer/{sid}   answer URL of an outbound call we placed (signed)
//!   GET      /plivo/ws/{sid}       the audio stream (signed upgrade)
//!   GET      /health
//!   POST     /call                 place an outbound call (X-Control-Token; local only)
//!   GET      /calls/{sid}          an outbound/inbound call's record once done (X-Control-Token)
//!
//! Only /plivo/* is exposed through the Cloudflare tunnel (cf-config.yml); /call,
//! /calls/* and /health answer 404 from outside.
//!
//! Every Plivo request is checked with X-Plivo-Signature-V3 against the public
//! URL (PUBLIC_BASE_URL), as Plivo signs the URL it called, not the local one.
//!
//! Environment: see `Config::from_env` below.

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use rustvani::axum::{
    body::Bytes,
    extract::{ws::{Message, WebSocket}, Path, State, WebSocketUpgrade},
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::mpsc;

use rustvani::frames::{ControlFrame, DataFrame, FrameHandler, FrameProcessor};
use rustvani::serializers::plivo_signature::{parse_form, validate_v3_signature};
use rustvani::serializers::{plivo_hang_up, PlivoCredentials, PlivoFrameSerializer, PlivoInputParams, PlivoStart};
use rustvani::services::stt::{PlivoSttConfig, PlivoSttHandler, SonioxRegion, SonioxSttConfig, SonioxSttHandler};
use rustvani::services::tts::{TtsSynthesizer, PocketTts, PocketTtsConfig, SynthTtsConfig, SynthTtsHandler, VartaloopSession, VartaloopTts, VartaloopTtsConfig};
use rustvani::transport::websocket::{PacingConfig, PlayoutStats, WebSocketParams, WebSocketTransport};
use rustvani::transport::TransportParams;
use rustvani::{
    shared_context, system_clock, AudioRawData, Frame, FrameDirection, FrameInner, LLMAssistantAggregator, LLMUserAggregator,
    OpenAILLMConfig, OpenAILLMHandler, PipelineParams, PipelineTask, SileroVadNative, SystemFrame, VadAnalyzer, VadParams,
};

const PIPELINE_RATE: u32 = 16_000;
const TTS_RATE: u32 = 24_000;
const END_MARKER: &str = "[END]";
const SILENCE_LINE: &str = "Hello? Kya aap line par hain?";
const FILLER_TAG: &str = "filler";

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Config {
    host: String,
    port: u16,
    public_base_url: String,
    verify_signatures: bool,
    plivo_auth_id: String,
    plivo_auth_token: String,
    plivo_api_base: String,
    /// Credentials for Plivo's STT API (default: the same account). The
    /// simulator signs with a throwaway token but transcribes with the real one.
    stt_auth_id: String,
    stt_auth_token: String,
    /// `wss://api.plivo.com`; the simulator points it at a local fake.
    stt_base: String,
    stt_provider: String,
    stt_languages: String,
    stt_keyterms: Vec<String>,
    soniox_api_key: String,
    soniox_region: String,
    gemini_api_key: String,
    llm_model: String,
    llm_base_url: String,
    tts_provider: String,
    tts_voice: String,
    pocket_url: String,
    vartaloop_api_key: String,
    owner_name: String,
    greeting: String,
    prompt_file: PathBuf,
    max_call_seconds: u64,
    max_concurrent_calls: usize,
    calls_dir: PathBuf,
    // outbound
    plivo_number: String,
    control_token: String,
    outbound_allowlist: Vec<String>,
    outbound_prefixes: Vec<String>,
    outbound_max_per_hour: usize,
    outbound_hours: String,
    utc_offset_minutes: i32,
    ring_timeout: u64,
    prompts_dir: PathBuf,
    outbound_persona: String,
    // turn-taking extras
    silence_prompt_seconds: f64,
    silence_prompts_before_hangup: u32,
    filler_after_ms: u64,
    filler_texts: Vec<String>,
    // latency, barge-in and audio
    barge: BargeCfg,
    vad_stop_secs: f32,
    audio_lead_ms: u64,
    audio_prebuffer_ms: u64,
    vartaloop_url: String,
    tts_digits: String,
    /// Rate the TTS is asked for and the pipeline's output runs at.
    out_rate: u32,
    tts_prefetch: usize,
    llm_hedge_ms: u64,
    llm_stall_ms: u64,
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).ok().filter(|v| !v.is_empty()).unwrap_or_else(|| d.to_string())
}

fn env_list(k: &str, d: &str) -> Vec<String> {
    env(k, d).split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect()
}

impl Config {
    fn from_env() -> Self {
        let auth_id = env("PLIVO_AUTH_ID", "");
        let auth_token = env("PLIVO_AUTH_TOKEN", "");
        let owner = env("OWNER_NAME", "Adi");
        Self {
            host: env("HOST", "127.0.0.1"),
            port: env("PORT", "7392").parse().unwrap_or(7392),
            public_base_url: env("PUBLIC_BASE_URL", "").trim_end_matches('/').to_string(),
            verify_signatures: !matches!(env("VERIFY_SIGNATURES", "true").to_lowercase().as_str(), "0" | "false" | "no" | "off"),
            stt_auth_id: env("PLIVO_STT_AUTH_ID", &auth_id),
            stt_auth_token: env("PLIVO_STT_AUTH_TOKEN", &auth_token),
            plivo_auth_id: auth_id,
            plivo_auth_token: auth_token,
            plivo_api_base: env("PLIVO_API_BASE", "https://api.plivo.com"),
            stt_base: env("PLIVO_STT_BASE", "wss://api.plivo.com"),
            stt_provider: env("STT_PROVIDER", "plivo"),
            stt_languages: env("STT_LANGUAGES", "hi,en"),
            stt_keyterms: env("STT_KEYTERMS", "").split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect(),
            soniox_api_key: env("SONIOX_API_KEY", ""),
            soniox_region: env("SONIOX_REGION", "in"),
            gemini_api_key: env("GEMINI_API_KEY", ""),
            llm_model: env("LLM_MODEL", "gemini-2.5-flash"),
            llm_base_url: env("LLM_BASE_URL", "https://generativelanguage.googleapis.com/v1beta/openai"),
            tts_provider: env("TTS_PROVIDER", "pocket"),
            tts_voice: env("TTS_VOICE", ""),
            pocket_url: env("POCKET_URL", "http://127.0.0.1:7395"),
            vartaloop_api_key: env("VARTALOOP_API_KEY", ""),
            greeting: env(
                "GREETING",
                &format!("Namaste, main {owner} ki AI assistant hoon. Call record ho sakti hai. Bataiye?"),
            ),
            owner_name: owner,
            prompt_file: PathBuf::from(env("PROMPT_FILE", "prompts/inbound.md")),
            max_call_seconds: env("MAX_CALL_SECONDS", "300").parse().unwrap_or(300),
            max_concurrent_calls: env("MAX_CONCURRENT_CALLS", "1").parse().unwrap_or(1),
            calls_dir: PathBuf::from(env("CALLS_DIR", "calls")),
            plivo_number: env("PLIVO_NUMBER", ""),
            control_token: env("CONTROL_TOKEN", ""),
            outbound_allowlist: env_list("OUTBOUND_ALLOWLIST", ""),
            outbound_prefixes: env_list("OUTBOUND_COUNTRY_PREFIXES", "+91"),
            outbound_max_per_hour: env("OUTBOUND_MAX_PER_HOUR", "5").parse().unwrap_or(5),
            outbound_hours: env("OUTBOUND_HOURS", "09:00-21:00"),
            utc_offset_minutes: env("UTC_OFFSET_MINUTES", "330").parse().unwrap_or(330),
            ring_timeout: env("RING_TIMEOUT", "45").parse().unwrap_or(45),
            prompts_dir: PathBuf::from(env("PROMPTS_DIR", "prompts")),
            outbound_persona: env("OUTBOUND_PERSONA", "outbound"),
            silence_prompt_seconds: env("SILENCE_PROMPT_SECONDS", "8").parse().unwrap_or(8.0),
            silence_prompts_before_hangup: env("SILENCE_PROMPTS_BEFORE_HANGUP", "2").parse().unwrap_or(2),
            filler_after_ms: env("FILLER_AFTER_MS", "1200").parse().unwrap_or(1200),
            filler_texts: env_list("FILLER_TEXTS", "Hmm.,Ji.,Achha."),
            barge: BargeCfg::from_level(&env("BARGE_IN", "medium")),
            vad_stop_secs: env("VAD_STOP_SECS", "0.6").parse().unwrap_or(0.6),
            audio_lead_ms: env("AUDIO_LEAD_MS", "200").parse().unwrap_or(200),
            audio_prebuffer_ms: env("AUDIO_PREBUFFER_MS", "80").parse().unwrap_or(80),
            vartaloop_url: env("VARTALOOP_URL", "wss://api.vartaloop.ai/v1/tts/stream"),
            tts_digits: env("TTS_DIGITS", "en"),
            out_rate: env("TTS_SAMPLE_RATE", if env("TTS_PROVIDER", "pocket") == "vartaloop" { "8000" } else { "24000" }).parse().unwrap_or(TTS_RATE),
            tts_prefetch: env("TTS_PREFETCH", "1").parse().unwrap_or(1),
            llm_hedge_ms: env("LLM_HEDGE_MS", "1800").parse().unwrap_or(1800),
            llm_stall_ms: env("LLM_STALL_MS", "8000").parse().unwrap_or(8000),
        }
    }

    fn public_ws_base(&self) -> String {
        self.public_base_url.replacen("https://", "wss://", 1).replacen("http://", "ws://", 1)
    }
}

/// How easily the caller's voice cuts the agent off (env `BARGE_IN`).
///
/// | level  | caller speech needed while the agent talks or a reply is pending | counts as speech  | lone "haan/hmm/ok" holds up to |
/// |--------|------------------------------------------------------------------|-------------------|--------------------------------|
/// | high   | none: every VAD start (0.25 s at confidence 0.5) cuts at once    | VAD confidence 0.5 | no guard (the old behaviour)   |
/// | medium | 450 ms of continuous speech (gaps under 200 ms bridged)          | confidence >= 0.6 | 1000 ms of speech              |
/// | low    | 800 ms of continuous speech                                      | confidence >= 0.7 | 1500 ms of speech              |
///
/// Speech that keeps going is never ignored: once the run reaches the guard's
/// limit it cuts whatever the words are. When the agent is quiet and no reply
/// is pending, every level starts the caller's turn at once, as before.
#[derive(Clone, Copy, Debug)]
struct BargeCfg {
    level: &'static str,
    min_speech_ms: f64,
    confidence: f32,
    gap_ms: f64,
    backchannel_max_ms: f64,
}

impl BargeCfg {
    fn from_level(l: &str) -> Self {
        match l.trim().to_lowercase().as_str() {
            "high" => Self { level: "high", min_speech_ms: 0.0, confidence: 0.5, gap_ms: 200.0, backchannel_max_ms: 0.0 },
            "low" => Self { level: "low", min_speech_ms: 800.0, confidence: 0.7, gap_ms: 200.0, backchannel_max_ms: 1500.0 },
            _ => Self { level: "medium", min_speech_ms: 450.0, confidence: 0.6, gap_ms: 200.0, backchannel_max_ms: 1000.0 },
        }
    }

    fn json(&self) -> Value {
        json!({ "level": self.level, "min_speech_ms": self.min_speech_ms, "confidence": self.confidence,
                "gap_ms": self.gap_ms, "backchannel_max_ms": self.backchannel_max_ms })
    }
}

/// True for a short acknowledgement that shouldn't cut the agent: "haan", "hmm", "ok", "ji", "achha"…
fn is_backchannel(text: &str) -> bool {
    const WORDS: &[&str] = &[
        "haan", "han", "ha", "haa", "haanji", "hanji", "hmm", "hm", "hmmm", "mm", "mhm", "uh", "huh", "ok", "okay", "okk", "ji", "jee",
        "achha", "acha", "accha", "achchha", "theek", "thik", "hai", "right", "yes", "yeah", "yup", "sahi", "bilkul", "ho", "हाँ", "हां",
        "हा", "हम्म", "हम", "जी", "ठीक", "है", "अच्छा", "ओके", "हाँजी", "हांजी", "बिल्कुल", "सही",
    ];
    let words: Vec<String> = text
        .split(|c: char| c.is_whitespace() || ",.!?।-".contains(c))
        .filter(|w| !w.is_empty())
        .map(|w| w.to_lowercase())
        .collect();
    !words.is_empty() && words.len() <= 3 && words.iter().all(|w| WORDS.contains(&w.as_str()))
}

#[derive(Clone, Debug)]
struct CallInfo {
    call_uuid: String,
    caller: String,
    to: String,
    direction: &'static str,
    persona: String,
    goal: String,
    info: String,
    /// Outbound: the filled-in persona prompt and the opening line made at /call time.
    prompt: String,
    opening: String,
    created: Instant,
    /// Outbound: Plivo's request_uuid, to match a hangup callback for a call nobody answered.
    request_uuid: String,
}

impl CallInfo {
    fn inbound(call_uuid: String, caller: String, to: String) -> Self {
        Self {
            call_uuid,
            caller,
            to,
            direction: "inbound",
            persona: "inbound".into(),
            goal: String::new(),
            info: String::new(),
            prompt: String::new(),
            opening: String::new(),
            created: Instant::now(),
            request_uuid: String::new(),
        }
    }
}

enum Tts {
    Pocket(Arc<PocketTts>),
    Vartaloop(Arc<VartaloopTts>),
}

struct App {
    cfg: Config,
    pending: Mutex<HashMap<String, CallInfo>>,
    active: AtomicUsize,
    tts: Tts,
    prompt: String,
    /// When each accepted outbound call was placed (sliding one-hour window).
    outbound_times: Mutex<VecDeque<Instant>>,
    /// Session id → saved call record.
    done: Mutex<HashMap<String, PathBuf>>,
    /// Pre-made "Hmm."-style clips (PCM16 at TTS_RATE), played when the LLM is slow.
    fillers: Mutex<Vec<bytes::Bytes>>,
    http: reqwest::Client,
    /// Each call opens its own warm Vartaloop socket with this.
    vartaloop_cfg: Option<VartaloopTtsConfig>,
}

type Shared = Arc<App>;

// ---------------------------------------------------------------------------
// Signatures
// ---------------------------------------------------------------------------

fn header<'a>(h: &'a HeaderMap, k: &str) -> &'a str {
    h.get(k).and_then(|v| v.to_str().ok()).unwrap_or("")
}

fn signed_ok(app: &App, method: &str, public_url: &str, headers: &HeaderMap, params: &[(String, String)]) -> bool {
    if !app.cfg.verify_signatures {
        return true;
    }
    validate_v3_signature(
        method,
        public_url,
        header(headers, "x-plivo-signature-v3-nonce"),
        &app.cfg.plivo_auth_token,
        header(headers, "x-plivo-signature-v3"),
        params,
    )
}

fn public_url(base: &str, uri: &Uri) -> String {
    format!("{}{}", base, uri.path_and_query().map(|p| p.as_str()).unwrap_or("/"))
}

/// Check a Plivo webhook; returns its params (query + form) or a 403.
fn check_plivo(app: &App, method: &Method, uri: &Uri, headers: &HeaderMap, body: &Bytes) -> Result<HashMap<String, String>, Response> {
    let form = if *method == Method::POST { parse_form(&String::from_utf8_lossy(body)) } else { Vec::new() };
    let url = public_url(&app.cfg.public_base_url, uri);
    if !signed_ok(app, method.as_str(), &url, headers, &form) {
        return Err((StatusCode::FORBIDDEN, "bad signature").into_response());
    }
    let mut all: HashMap<String, String> = uri.query().map(parse_form).unwrap_or_default().into_iter().collect();
    all.extend(form);
    Ok(all)
}

fn xml(body: &str) -> Response {
    (
        [(rustvani::axum::http::header::CONTENT_TYPE, "application/xml")],
        format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Response>{body}</Response>"),
    )
        .into_response()
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}

fn new_sid() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..16].to_string()
}

// ---------------------------------------------------------------------------
// Webhooks
// ---------------------------------------------------------------------------

async fn answer(State(app): State<Shared>, method: Method, uri: Uri, headers: HeaderMap, body: Bytes) -> Response {
    let p = match check_plivo(&app, &method, &uri, &headers, &body) {
        Ok(p) => p,
        Err(r) => return r,
    };
    if app.active.load(Ordering::SeqCst) >= app.cfg.max_concurrent_calls {
        return xml(r#"<Hangup reason="busy"/>"#);
    }
    let sid = new_sid();
    let info = CallInfo::inbound(
        p.get("CallUUID").cloned().unwrap_or_default(),
        p.get("From").cloned().unwrap_or_default(),
        p.get("To").cloned().unwrap_or_default(),
    );
    log::info!("answer: call {} from {} → session {sid}", info.call_uuid, info.caller);
    app.pending.lock().unwrap().insert(sid.clone(), info);
    stream_xml(&app, &sid)
}

/// The answer URL of an outbound call placed by `POST /call`: the session id is in the path.
async fn answer_outbound(State(app): State<Shared>, Path(sid): Path<String>, method: Method, uri: Uri, headers: HeaderMap, body: Bytes) -> Response {
    let p = match check_plivo(&app, &method, &uri, &headers, &body) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let busy = app.active.load(Ordering::SeqCst) >= app.cfg.max_concurrent_calls;
    {
        let mut pending = app.pending.lock().unwrap();
        match pending.get_mut(&sid) {
            Some(c) if c.direction == "outbound" => {
                if busy {
                    pending.remove(&sid);
                    return xml(r#"<Hangup reason="busy"/>"#);
                }
                c.call_uuid = p.get("CallUUID").cloned().unwrap_or_default();
                log::info!("answer (outbound): call {} to {} picked up → session {sid}", c.call_uuid, c.to);
            }
            _ => {
                log::warn!("answer (outbound): unknown session {sid}");
                return xml(r#"<Hangup reason="rejected"/>"#);
            }
        }
    }
    stream_xml(&app, &sid)
}

fn stream_xml(app: &App, sid: &str) -> Response {
    let ws_url = format!("{}/plivo/ws/{sid}", app.cfg.public_ws_base());
    let status_url = format!("{}/plivo/stream-status", app.cfg.public_base_url);
    xml(&format!(
        r#"<Stream bidirectional="true" keepCallAlive="true" contentType="audio/x-mulaw;rate=8000" streamTimeout="{}" statusCallbackUrl="{}" statusCallbackMethod="POST">{}</Stream>"#,
        app.cfg.max_call_seconds + 60,
        xml_escape(&status_url),
        xml_escape(&ws_url)
    ))
}

async fn plivo_event(State(app): State<Shared>, method: Method, uri: Uri, headers: HeaderMap, body: Bytes) -> Response {
    let p = match check_plivo(&app, &method, &uri, &headers, &body) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let keep = ["CallUUID", "RequestUUID", "Event", "CallStatus", "HangupCause", "HangupCauseName", "Duration", "BillDuration", "TotalCost", "StatusReason", "Direction"];
    let rec: serde_json::Map<String, serde_json::Value> =
        keep.iter().filter_map(|k| p.get(*k).map(|v| (k.to_string(), json!(v)))).collect();
    let line = json!({ "at": chrono::Local::now().to_rfc3339(), "path": uri.path(), "params": rec });
    let _ = std::fs::create_dir_all(&app.cfg.calls_dir);
    use std::io::Write;
    if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(app.cfg.calls_dir.join("plivo-events.log")) {
        let _ = writeln!(f, "{line}");
    }
    // An outbound call that ended before it was answered (busy, no answer, rejected): close
    // its session with a short record, so `GET /calls/{sid}` (and the CLI) stop waiting.
    if uri.path() == "/plivo/hangup" {
        if let Some(ru) = p.get("RequestUUID").filter(|r| !r.is_empty()) {
            let found = {
                let mut pending = app.pending.lock().unwrap();
                let sid = pending.iter().find(|(_, c)| c.direction == "outbound" && c.request_uuid == *ru).map(|(k, _)| k.clone());
                sid.and_then(|sid| pending.remove(&sid).map(|c| (sid, c)))
            };
            if let Some((sid, c)) = found {
                let now = chrono::Local::now();
                let record = json!({
                    "engine": "rustvani", "session": sid, "direction": "outbound", "persona": c.persona,
                    "caller": c.caller, "to": c.to, "goal": c.goal, "info": c.info,
                    "call_uuid": p.get("CallUUID").cloned().unwrap_or_default(),
                    "started_at": now.to_rfc3339(), "duration_s": 0, "end_reason": "not_answered",
                    "hangup_cause": p.get("HangupCauseName").or(p.get("HangupCause")).cloned().unwrap_or_default(),
                    "outcome": { "summary": "The call was not answered.", "goal_achieved": false },
                    "transcript": [], "events": [],
                });
                let path = app.cfg.calls_dir.join(format!("{}-outbound-{sid}.json", now.format("%Y%m%d-%H%M%S")));
                if std::fs::write(&path, serde_json::to_string_pretty(&record).unwrap_or_default()).is_ok() {
                    log::info!("outbound session {sid} to {} was not answered", c.to);
                    app.done.lock().unwrap().insert(sid, path);
                }
            }
        }
    }
    "ok".into_response()
}

async fn health(State(app): State<Shared>) -> Response {
    let c = &app.cfg;
    rustvani::axum::Json(json!({
        "ok": true,
        "engine": "rustvani",
        "active_calls": app.active.load(Ordering::SeqCst),
        "stt": c.stt_provider,
        "tts": c.tts_provider,
        "llm": c.llm_model,
        "outbound_ready": !(c.control_token.is_empty() || c.plivo_number.is_empty() || c.plivo_auth_id.is_empty() || c.public_base_url.is_empty()),
        "outbound_allowlist_size": c.outbound_allowlist.len(),
        "fillers": app.fillers.lock().unwrap().len(),
        "barge_in": c.barge.level,
        "tts_sample_rate": c.out_rate,
        "audio_lead_ms": c.audio_lead_ms,
    }))
    .into_response()
}

// ---------------------------------------------------------------------------
// Outbound: POST /call and GET /calls/{sid} (local port only)
// ---------------------------------------------------------------------------

/// Constant-time comparison (of SHA-256 digests, so the length doesn't leak either).
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    let (x, y) = (Sha256::digest(a), Sha256::digest(b));
    x.iter().zip(y.iter()).fold(0u8, |acc, (p, q)| acc | (p ^ q)) == 0
}

fn control_ok(app: &App, headers: &HeaderMap) -> bool {
    !app.cfg.control_token.is_empty() && ct_eq(header(headers, "x-control-token").as_bytes(), app.cfg.control_token.as_bytes())
}

fn valid_e164(s: &str) -> bool {
    let Some(d) = s.strip_prefix('+') else { return false };
    (8..=15).contains(&d.len()) && d.bytes().all(|b| b.is_ascii_digit()) && !d.starts_with('0')
}

fn parse_hhmm(s: &str) -> Option<u32> {
    let (h, m) = s.trim().split_once(':')?;
    let (h, m): (u32, u32) = (h.parse().ok()?, m.parse().ok()?);
    (m < 60 && h * 60 + m <= 1440).then_some(h * 60 + m)
}

/// `"09:00-21:00"`: start included, end excluded; a window may wrap midnight ("22:00-06:00").
/// A malformed window allows nothing.
fn within_hours(spec: &str, now_min: u32) -> bool {
    let Some((a, b)) = spec.split_once('-') else { return false };
    let (Some(a), Some(b)) = (parse_hhmm(a), parse_hhmm(b)) else { return false };
    if a <= b { now_min >= a && now_min < b } else { now_min >= a || now_min < b }
}

fn local_minutes(offset_min: i32) -> u32 {
    use chrono::Timelike;
    let t = chrono::Utc::now() + chrono::Duration::minutes(offset_min as i64);
    t.hour() * 60 + t.minute()
}

fn jerr(code: StatusCode, msg: impl Into<String>) -> Response {
    (code, rustvani::axum::Json(json!({ "error": msg.into() }))).into_response()
}

fn truncate(s: &str, n: usize) -> String {
    s.chars().take(n).collect()
}

fn fill_prompt(template: &str, owner: &str, caller: &str, to: &str, goal: &str, info: &str) -> String {
    let info = if info.is_empty() { "(nothing beyond the goal)" } else { info };
    let goal = if goal.is_empty() { "(none given)" } else { goal };
    template
        .replace("{owner}", owner)
        .replace("{caller}", if caller.is_empty() { "unknown" } else { caller })
        .replace("{to}", if to.is_empty() { "the other person" } else { to })
        .replace("{info}", info)
        .replace("{goal}", goal)
}

/// One non-streamed chat completion on the OpenAI-compatible endpoint (Gemini).
async fn llm_complete(app: &App, system: &str, user: &str, max_tokens: u32) -> Result<String, String> {
    let body = json!({
        "model": app.cfg.llm_model,
        "messages": [{ "role": "system", "content": system }, { "role": "user", "content": user }],
        "temperature": 0.4,
        "max_tokens": max_tokens,
        "reasoning_effort": "none",
        "stream": false,
    });
    let url = format!("{}/chat/completions", app.cfg.llm_base_url.trim_end_matches('/'));
    let mut last = String::new();
    for attempt in 0..2 {
        let r = app.http.post(&url).bearer_auth(&app.cfg.gemini_api_key).json(&body).timeout(Duration::from_secs(30)).send().await;
        let r = match r {
            Ok(r) => r,
            Err(e) => {
                last = format!("LLM request failed: {}", e.without_url());
                continue;
            }
        };
        let status = r.status();
        let text = r.text().await.unwrap_or_default();
        if status.is_server_error() && attempt == 0 {
            last = format!("LLM HTTP {status}");
            continue;
        }
        if !status.is_success() {
            return Err(format!("LLM HTTP {status}: {}", truncate(&text, 300)));
        }
        let v: Value = serde_json::from_str(&text).map_err(|e| format!("LLM reply not JSON: {e}"))?;
        return v["choices"][0]["message"]["content"]
            .as_str()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "LLM reply had no text".to_string());
    }
    Err(last)
}

/// The first `{`…last `}` of a reply, parsed (models sometimes wrap JSON in fences).
fn extract_json(s: &str) -> Option<Value> {
    let (a, b) = (s.find('{')?, s.rfind('}')?);
    (a < b).then(|| serde_json::from_str::<Value>(&s[a..=b]).ok()).flatten().filter(|v| v.is_object())
}

fn has_devanagari(s: &str) -> bool {
    s.chars().any(|c| ('\u{0900}'..='\u{097F}').contains(&c))
}

/// The outbound opening, written by the LLM for this call's goal. It must disclose that an
/// AI is calling; if the model leaves that out, the disclosure is put in front.
async fn make_opening(app: &App, system: &str) -> String {
    let owner = &app.cfg.owner_name;
    let fixed = format!(
        "Namaste, main {owner} ki AI assistant bol rahi hoon, {owner} ki taraf se call kar rahi hoon. Yeh call record ho sakti hai. Kya abhi ek minute baat ho sakti hai?"
    );
    let instr = format!(
        "Write ONLY your opening line for when the person picks up: say you are an AI assistant calling for {owner}, \
         mention briefly that the call may be recorded, and state the purpose. Max 2 short sentences, Roman-script Hinglish. No [END]."
    );
    match llm_complete(app, system, &instr, 150).await {
        Ok(t) => {
            let t = t.replace(END_MARKER, "").trim().trim_matches('"').trim().to_string();
            if t.is_empty() || t.chars().count() > 300 || has_devanagari(&t) {
                fixed
            } else if !t.contains("AI") {
                format!("Namaste, main {owner} ki AI assistant bol rahi hoon. {t}")
            } else {
                t
            }
        }
        Err(e) => {
            log::warn!("outbound opening: {e}; using the fixed opening");
            fixed
        }
    }
}

#[derive(Deserialize)]
struct CallReq {
    to: String,
    goal: String,
    #[serde(default)]
    info: String,
    #[serde(default)]
    persona: Option<String>,
    #[serde(default)]
    confirm: bool,
}

async fn place_call(State(app): State<Shared>, headers: HeaderMap, body: Bytes) -> Response {
    let cfg = &app.cfg;
    if !control_ok(&app, &headers) {
        return jerr(StatusCode::UNAUTHORIZED, "missing or wrong X-Control-Token");
    }
    let req: CallReq = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => return jerr(StatusCode::BAD_REQUEST, format!("bad JSON: {e}")),
    };
    let to = req.to.trim().to_string();
    if !valid_e164(&to) {
        return jerr(StatusCode::BAD_REQUEST, "to must be E.164, e.g. +9198xxxxxxxx");
    }
    if !cfg.outbound_prefixes.iter().any(|p| to.starts_with(p.as_str())) {
        return jerr(
            StatusCode::BAD_REQUEST,
            format!("only numbers starting with {} can be called (Plivo India: both legs of a call must be in India)", cfg.outbound_prefixes.join(", ")),
        );
    }
    let goal = req.goal.trim().to_string();
    if goal.is_empty() {
        return jerr(StatusCode::BAD_REQUEST, "goal is required");
    }
    let persona = req.persona.clone().filter(|p| !p.trim().is_empty()).unwrap_or_else(|| cfg.outbound_persona.clone());
    if persona == "inbound" || !persona.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-') {
        return jerr(StatusCode::BAD_REQUEST, format!("bad persona {persona:?}"));
    }
    let Ok(template) = std::fs::read_to_string(cfg.prompts_dir.join(format!("{persona}.md"))) else {
        return jerr(StatusCode::BAD_REQUEST, format!("no persona prompt prompts/{persona}.md"));
    };
    if !cfg.outbound_allowlist.iter().any(|n| *n == to) && !req.confirm {
        return jerr(StatusCode::FORBIDDEN, "number not in OUTBOUND_ALLOWLIST; resend with confirm=true (CLI: --confirm)");
    }
    if !within_hours(&cfg.outbound_hours, local_minutes(cfg.utc_offset_minutes)) {
        return jerr(StatusCode::FORBIDDEN, format!("outside OUTBOUND_HOURS {} (local time, UTC offset {} min)", cfg.outbound_hours, cfg.utc_offset_minutes));
    }
    let missing: Vec<&str> = [
        ("PLIVO_AUTH_ID", &cfg.plivo_auth_id),
        ("PLIVO_AUTH_TOKEN", &cfg.plivo_auth_token),
        ("PLIVO_NUMBER", &cfg.plivo_number),
        ("PUBLIC_BASE_URL", &cfg.public_base_url),
    ]
    .iter()
    .filter(|(_, v)| v.is_empty())
    .map(|(k, _)| *k)
    .collect();
    if !missing.is_empty() {
        return jerr(StatusCode::SERVICE_UNAVAILABLE, format!("not configured: {}", missing.join(", ")));
    }
    // Rate limit: reserve a slot now (released if Plivo refuses the call).
    let slot = Instant::now();
    {
        let mut q = app.outbound_times.lock().unwrap();
        while q.front().is_some_and(|t| t.elapsed() > Duration::from_secs(3600)) {
            q.pop_front();
        }
        if q.len() >= cfg.outbound_max_per_hour {
            return jerr(StatusCode::TOO_MANY_REQUESTS, format!("OUTBOUND_MAX_PER_HOUR={} reached", cfg.outbound_max_per_hour));
        }
        q.push_back(slot);
    }
    let release = |app: &App| {
        let mut q = app.outbound_times.lock().unwrap();
        if let Some(i) = q.iter().position(|t| *t == slot) {
            q.remove(i);
        }
    };

    let sid = new_sid();
    let system = fill_prompt(&template, &cfg.owner_name, &cfg.plivo_number, &to, &goal, req.info.trim());
    let opening = make_opening(&app, &system).await;
    {
        let mut pending = app.pending.lock().unwrap();
        pending.retain(|_, c| c.created.elapsed() < Duration::from_secs(600));
        pending.insert(
            sid.clone(),
            CallInfo {
                call_uuid: String::new(),
                caller: cfg.plivo_number.clone(),
                to: to.clone(),
                direction: "outbound",
                persona: persona.clone(),
                goal: goal.clone(),
                info: req.info.trim().to_string(),
                prompt: system,
                opening: opening.clone(),
                created: Instant::now(),
                request_uuid: String::new(),
            },
        );
    }
    let answer_url = format!("{}/plivo/answer/{sid}", cfg.public_base_url);
    let plivo_body = json!({
        "from": cfg.plivo_number.trim_start_matches('+'),
        "to": to.trim_start_matches('+'),
        "answer_url": answer_url,
        "answer_method": "POST",
        "hangup_url": format!("{}/plivo/hangup", cfg.public_base_url),
        "hangup_method": "POST",
        "ring_timeout": cfg.ring_timeout,
        "time_limit": cfg.max_call_seconds + 30,
    });
    let url = format!("{}/v1/Account/{}/Call/", cfg.plivo_api_base, cfg.plivo_auth_id);
    let res = app.http.post(&url).basic_auth(&cfg.plivo_auth_id, Some(&cfg.plivo_auth_token)).json(&plivo_body).timeout(Duration::from_secs(20)).send().await;
    let fail = |app: &App, code: StatusCode, v: Value| {
        release(app);
        app.pending.lock().unwrap().remove(&sid);
        (code, rustvani::axum::Json(v)).into_response()
    };
    match res {
        Ok(r) if r.status().is_success() => {
            let v: Value = r.json().await.unwrap_or(Value::Null);
            if let Some(c) = app.pending.lock().unwrap().get_mut(&sid) {
                c.request_uuid = v["request_uuid"].as_str().unwrap_or("").to_string();
            }
            log::info!("outbound call to {to} placed: session {sid}, request {}", v["request_uuid"].as_str().unwrap_or("?"));
            rustvani::axum::Json(json!({ "session": sid, "to": to, "opening": opening, "answer_url": answer_url, "plivo": v })).into_response()
        }
        Ok(r) => {
            let status = r.status().as_u16();
            let text = r.text().await.unwrap_or_default();
            log::warn!("Plivo refused the outbound call to {to}: HTTP {status}");
            fail(&app, StatusCode::BAD_GATEWAY, json!({ "error": "Plivo refused the call", "status": status, "body": truncate(&text, 500) }))
        }
        Err(e) => fail(&app, StatusCode::BAD_GATEWAY, json!({ "error": format!("Plivo request failed: {}", e.without_url()) })),
    }
}

async fn call_status(State(app): State<Shared>, Path(sid): Path<String>, headers: HeaderMap) -> Response {
    if !control_ok(&app, &headers) {
        return jerr(StatusCode::UNAUTHORIZED, "missing or wrong X-Control-Token");
    }
    let done = app.done.lock().unwrap().get(&sid).cloned();
    if let Some(p) = done {
        let mut v: Value = std::fs::read_to_string(&p).ok().and_then(|t| serde_json::from_str(&t).ok()).unwrap_or(json!({}));
        v["status"] = json!("done");
        v["file"] = json!(p.display().to_string());
        return rustvani::axum::Json(v).into_response();
    }
    let status = if app.pending.lock().unwrap().contains_key(&sid) { "pending" } else { "in_progress_or_unknown" };
    rustvani::axum::Json(json!({ "status": status })).into_response()
}

async fn stream(State(app): State<Shared>, Path(sid): Path<String>, uri: Uri, headers: HeaderMap, ws: WebSocketUpgrade) -> Response {
    let url = public_url(&app.cfg.public_ws_base(), &uri);
    if !signed_ok(&app, "GET", &url, &headers, &[]) {
        return (StatusCode::FORBIDDEN, "bad signature").into_response();
    }
    let Some(info) = app.pending.lock().unwrap().remove(&sid) else {
        return (StatusCode::FORBIDDEN, "unknown session").into_response();
    };
    ws.on_upgrade(move |socket| handle_call(socket, app, sid, info))
}

// ---------------------------------------------------------------------------
// Call record + [END] handling (three taps on the pipeline)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct CallState {
    events: Vec<serde_json::Value>,
    transcript: Vec<serde_json::Value>,
    reply_text: String,
    /// Held back from TTS: a tail that could be the start of `[END]`.
    held: String,
    end_requested: bool,
    caller_stopped_at: Option<Instant>,
    reply_first_audio: Option<Instant>,
    reply_audio_bytes: usize,
    /// When the audio sent so far will have finished playing at Plivo (it
    /// plays in real time from when it arrives).
    playback_until: Option<Instant>,
    // --- turn-taking extras (silence prompts, filler, outbound opening)
    caller_speaking: bool,
    caller_spoke: bool,
    /// Caller speech that started before this is dropped (outbound: the callee's
    /// "Hello?" is answered by the opening itself). Inbound: the call start.
    opening_at: Option<Instant>,
    turn_ignored: bool,
    turn_has_text: bool,
    /// Last caller speech start/stop, LLM text or agent turn end.
    last_activity: Option<Instant>,
    /// A reply is expected (caller turn closed with words, or a fixed line was pushed).
    awaiting_since: Option<Instant>,
    turn_seq: u64,
    turn_end_at: Option<Instant>,
    /// The caller turn the agent's latest reply audio belongs to.
    audio_seq: u64,
    filler_seq: u64,
    silence_prompts: u32,
    end_hint: Option<&'static str>,
    // --- barge-in gate
    /// What is actually playing at Plivo (the paced sender's clock).
    playout: Option<Arc<Mutex<PlayoutStats>>>,
    /// Current run of caller speech (VAD windows at the barge confidence), ms.
    run_ms: f64,
    last_voiced: Option<Instant>,
    /// A caller turn that started while the agent was busy, waiting to be judged.
    barge: Option<Barge>,
    // --- per-turn stage timing
    raw_vad_stop_at: Option<Instant>,
    stt_final_at: Option<Instant>,
    llm_first_at: Option<Instant>,
}

struct Barge {
    started: Instant,
    accepted: bool,
    /// Final text segments held back until the turn is judged.
    held: Vec<Frame>,
    held_text: String,
    partial: String,
    max_run_ms: f64,
    agent_audible: bool,
}

impl CallState {
    /// The agent is talking (by the playout clock) or a reply is on its way.
    fn agent_busy(&self) -> (bool, bool) {
        let audible = self.playout.as_ref().map(|p| p.lock().unwrap().playing(tokio::time::Instant::now())).unwrap_or(false)
            || self.playback_until.is_some_and(|u| u > Instant::now() + Duration::from_millis(50));
        (audible, self.awaiting_since.is_some_and(|a| a.elapsed() < Duration::from_secs(15)))
    }
}

/// What the VAD probe asks the gate task to do.
enum GateMsg {
    Accept { cut: bool, held: Vec<Frame>, held_text: String, run_ms: f64, after_ms: f64, why: &'static str },
}

/// Wraps the Silero VAD: every 32 ms window it updates the caller's speech run and,
/// when a turn is waiting to be judged (the caller started while the agent was busy),
/// decides whether it is a real interruption.
struct VadProbe {
    inner: Arc<SileroVadNative>,
    state: Arc<Mutex<CallState>>,
    cfg: BargeCfg,
    window_ms: f64,
    tx: mpsc::UnboundedSender<GateMsg>,
}

#[async_trait]
impl VadAnalyzer for VadProbe {
    fn num_frames_required(&self) -> usize {
        self.inner.num_frames_required()
    }

    fn sample_rate(&self) -> u32 {
        self.inner.sample_rate()
    }

    async fn voice_confidence(&self, audio: Vec<u8>) -> f32 {
        let c = self.inner.voice_confidence(audio).await;
        let now = Instant::now();
        let msg = {
            let mut s = self.state.lock().unwrap();
            if c >= self.cfg.confidence {
                s.run_ms += self.window_ms;
                s.last_voiced = Some(now);
            } else if s.last_voiced.map_or(true, |t| now.duration_since(t).as_secs_f64() * 1000.0 > self.cfg.gap_ms) {
                s.run_ms = 0.0;
            }
            let run = s.run_ms;
            let (audible, pending) = s.agent_busy();
            let cfg = self.cfg;
            match s.barge.as_mut() {
                Some(b) if !b.accepted => {
                    b.max_run_ms = b.max_run_ms.max(run);
                    let after = now.duration_since(b.started).as_secs_f64() * 1000.0;
                    let decide = |b: &mut Barge, cut: bool, why: &'static str| {
                        b.accepted = true;
                        Some(GateMsg::Accept { cut, held: std::mem::take(&mut b.held), held_text: b.held_text.clone(), run_ms: run, after_ms: after, why })
                    };
                    if !audible && !pending {
                        // The agent finished meanwhile: an ordinary turn, nothing to cut.
                        decide(b, false, "agent_finished")
                    } else if run >= cfg.min_speech_ms {
                        let words = if b.held_text.is_empty() { b.partial.clone() } else { format!("{} {}", b.held_text, b.partial) };
                        if is_backchannel(&words) && run < cfg.backchannel_max_ms {
                            None // a lone "haan"/"hmm" so far: keep listening
                        } else {
                            decide(b, true, "speech")
                        }
                    } else {
                        None
                    }
                }
                _ => None,
            }
        };
        if let Some(m) = msg {
            let _ = self.tx.send(m);
        }
        c
    }
}

struct Tap {
    role: &'static str,
    out_rate: u32,
    vad_stop_ms: u64,
    barge: BargeCfg,
    t0: Instant,
    state: Arc<Mutex<CallState>>,
    push_tx: Arc<Mutex<Option<mpsc::Sender<(Frame, FrameDirection)>>>>,
    ending: Arc<AtomicBool>,
}

impl Tap {
    fn now(&self) -> f64 {
        (self.t0.elapsed().as_secs_f64() * 100.0).round() / 100.0
    }
}

/// Split `text` into (what may go on, what must be held because it could be the start of the marker).
fn hold_marker_prefix(text: &str) -> (String, String) {
    for k in (1..END_MARKER.len()).rev() {
        if text.ends_with(&END_MARKER[..k]) {
            return (text[..text.len() - k].to_string(), END_MARKER[..k].to_string());
        }
    }
    (text.to_string(), String::new())
}

#[async_trait]
impl FrameHandler for Tap {
    async fn on_process_frame(&self, processor: &FrameProcessor, frame: Frame, direction: FrameDirection) -> rustvani::Result<()> {
        if direction != FrameDirection::Downstream {
            return processor.push_frame(frame, direction).await;
        }
        if self.role == "in" {
            if matches!(frame.inner, FrameInner::System(SystemFrame::VADUserStoppedSpeaking { .. })) {
                self.state.lock().unwrap().raw_vad_stop_at = Some(Instant::now());
            }
            return processor.push_frame(frame, direction).await;
        }
        if self.role == "stt" && matches!(frame.inner, FrameInner::System(SystemFrame::VADUserStoppedSpeaking { .. })) {
            let mut frame = frame;
            {
                let t = self.now();
                let now = Instant::now();
                let mut s = self.state.lock().unwrap();
                s.caller_stopped_at = Some(now);
                s.caller_speaking = false;
                s.last_activity = Some(now);
                // A turn that began while the agent was busy and never became a real
                // interruption: its words are dropped (no reply, the agent carried on).
                let barge_ignored = match s.barge.take() {
                    Some(b) if !b.accepted => {
                        let words = match &frame.inner {
                            FrameInner::System(SystemFrame::VADUserStoppedSpeaking { transcript: Some(td), .. }) => td.text.clone(),
                            _ => String::new(),
                        };
                        let words = format!("{} {}", b.held_text, words).trim().to_string();
                        s.events.push(json!({ "t": t, "event": "barge_in_ignored", "speech_ms": b.max_run_ms.round(),
                            "agent_audible": b.agent_audible, "text": words, "partial": b.partial }));
                        true
                    }
                    _ => false,
                };
                if !barge_ignored {
                    s.stt_final_at = Some(now);
                    s.llm_first_at = None;
                }
                let ignored = s.turn_ignored || barge_ignored;
                if let FrameInner::System(SystemFrame::VADUserStoppedSpeaking { transcript, .. }) = &mut frame.inner {
                    if ignored {
                        // Dropping the words leaves the aggregator an empty turn: no LLM run.
                        if let Some(td) = transcript.take() {
                            s.events.push(json!({ "t": t, "event": "caller_words_ignored", "text": td.text }));
                        }
                    } else if let Some(td) = transcript {
                        if !td.text.trim().is_empty() {
                            s.turn_has_text = true;
                        }
                        s.transcript.push(json!({ "t": t, "role": "caller", "text": td.text }));
                    }
                }
                if s.turn_has_text && !ignored {
                    s.turn_seq += 1;
                    s.turn_end_at = Some(now);
                    s.awaiting_since = Some(now);
                }
                s.turn_has_text = false;
            }
            return processor.push_frame(frame, direction).await;
        }
        match (self.role, &frame.inner) {
            ("stt", FrameInner::Data(DataFrame::Transcription(td))) if td.finalized => {
                let t = self.now();
                let mut s = self.state.lock().unwrap();
                if let Some(b) = s.barge.as_mut().filter(|b| !b.accepted) {
                    // Not judged yet: hold the words; the gate releases them if the turn counts.
                    b.held_text = format!("{} {}", b.held_text, td.text).trim().to_string();
                    b.held.push(frame.clone());
                    return Ok(());
                }
                if s.turn_ignored {
                    s.events.push(json!({ "t": t, "event": "caller_words_ignored", "text": td.text }));
                    return Ok(());
                }
                s.turn_has_text = true;
                s.transcript.push(json!({ "t": t, "role": "caller", "text": td.text, "segment": true }));
            }
            ("stt", FrameInner::System(SystemFrame::VADUserStartedSpeaking { .. })) => {
                let interrupt_now = {
                    let t = self.now();
                    let now = Instant::now();
                    let mut s = self.state.lock().unwrap();
                    s.caller_speaking = true;
                    s.caller_spoke = true;
                    s.silence_prompts = 0;
                    s.last_activity = Some(now);
                    s.turn_ignored = s.opening_at.map_or(true, |o| now < o);
                    let ignored = s.turn_ignored;
                    let (audible, pending) = s.agent_busy();
                    let gate = !ignored && (audible || pending) && self.barge.min_speech_ms > 0.0;
                    let run = s.run_ms;
                    s.events.push(if ignored {
                        json!({ "t": t, "event": "caller_speech_start", "before_opening": true })
                    } else {
                        json!({ "t": t, "event": "caller_speech_start", "agent_audible": audible, "reply_pending": pending, "judged": gate })
                    });
                    if gate {
                        s.barge = Some(Barge { started: now, accepted: false, held: Vec::new(), held_text: String::new(), partial: String::new(), max_run_ms: run, agent_audible: audible });
                    } else {
                        s.barge = None;
                    }
                    !ignored && !gate
                };
                processor.push_frame(frame, direction).await?;
                if interrupt_now {
                    // The agent is quiet (or BARGE_IN=high): the caller's turn starts at once.
                    processor.broadcast_interruption().await?;
                }
                return Ok(());
            }
            ("stt", FrameInner::Data(DataFrame::Transcription(td))) if !td.finalized => {
                let mut s = self.state.lock().unwrap();
                if let Some(b) = s.barge.as_mut().filter(|b| !b.accepted) {
                    b.partial = td.text.clone();
                }
            }
            ("llm", FrameInner::Data(DataFrame::LLMText(text))) => {
                // Strip [END] (it may arrive split over several tokens) before TTS sees it.
                let out = {
                    let mut s = self.state.lock().unwrap();
                    s.last_activity = Some(Instant::now());
                    if s.llm_first_at.is_none() && s.stt_final_at.is_some() {
                        s.llm_first_at = Some(Instant::now());
                    }
                    let mut buf = std::mem::take(&mut s.held);
                    buf.push_str(text);
                    if buf.contains(END_MARKER) {
                        s.end_requested = true;
                        buf = buf.replace(END_MARKER, "");
                    }
                    let (go, hold) = hold_marker_prefix(&buf);
                    s.held = hold;
                    s.reply_text.push_str(&go);
                    go
                };
                if !out.is_empty() {
                    processor.push_frame(Frame::llm_text(out), direction).await?;
                }
                return Ok(());
            }
            ("llm", FrameInner::Control(ControlFrame::LLMFullResponseEnd)) => {
                let flush = {
                    let mut s = self.state.lock().unwrap();
                    let held = std::mem::take(&mut s.held);
                    s.reply_text.push_str(&held);
                    let text = std::mem::take(&mut s.reply_text);
                    let t = self.now();
                    if !text.trim().is_empty() {
                        let end = s.end_requested;
                        s.transcript.push(json!({ "t": t, "role": "agent", "text": text.trim(), "ends_call": end }));
                    }
                    held
                };
                if !flush.is_empty() {
                    processor.push_frame(Frame::llm_text(flush), direction).await?;
                }
            }
            ("llm", FrameInner::System(SystemFrame::Interruption)) => {
                // rustvani broadcasts an interruption on every VAD start, also
                // when the agent is quiet; only a reply still being generated
                // is recorded as cut here (playback is judged in the tts tap).
                let mut s = self.state.lock().unwrap();
                let partial = std::mem::take(&mut s.reply_text);
                s.held.clear();
                let t = self.now();
                if !partial.trim().is_empty() {
                    s.transcript.push(json!({ "t": t, "role": "agent", "text": partial.trim(), "interrupted": true }));
                }
            }
            ("tts", FrameInner::Data(DataFrame::OutputAudioRaw(a))) if a.transport_source.as_deref() == Some(FILLER_TAG) => {
                // A filler clip: it plays, but it isn't part of any reply.
                let mut s = self.state.lock().unwrap();
                let secs = a.audio.len() as f64 / (a.sample_rate.max(1) as f64 * 2.0);
                let now = Instant::now();
                let from = s.playback_until.filter(|u| *u > now).unwrap_or(now);
                s.playback_until = Some(from + Duration::from_secs_f64(secs));
            }
            ("tts", FrameInner::Data(DataFrame::OutputAudioRaw(a))) => {
                let mut s = self.state.lock().unwrap();
                s.audio_seq = s.turn_seq;
                if s.reply_first_audio.is_none() {
                    s.reply_first_audio = Some(Instant::now());
                    s.reply_audio_bytes = 0;
                    if let Some(stop) = s.caller_stopped_at.take() {
                        let ms = stop.elapsed().as_millis() as u64;
                        let t = self.now();
                        s.events.push(json!({ "t": t, "event": "first_agent_audio", "ms_after_caller_vad_stop": ms }));
                        // Where the wait went, stage by stage (raw VAD stop is stop_secs after the last word).
                        let now = Instant::now();
                        let ms_between = |a: Option<Instant>, b: Option<Instant>| match (a, b) {
                            (Some(a), Some(b)) if b >= a => json!((b - a).as_millis() as u64),
                            _ => Value::Null,
                        };
                        let (raw, stt, llm) = (s.raw_vad_stop_at, s.stt_final_at, s.llm_first_at);
                        s.events.push(json!({ "t": t, "event": "turn_timing",
                            "vad_stop_to_stt_final_ms": ms_between(raw, stt),
                            "stt_final_to_llm_first_token_ms": ms_between(stt, llm),
                            "llm_first_token_to_tts_audio_ms": ms_between(llm, Some(now)),
                            "vad_stop_to_tts_audio_ms": ms_between(raw, Some(now)),
                            "silence_before_vad_stop_ms": self.vad_stop_ms }));
                        s.raw_vad_stop_at = None;
                        s.stt_final_at = None;
                        s.llm_first_at = None;
                    }
                }
                s.reply_audio_bytes += a.audio.len();
                let secs = a.audio.len() as f64 / (a.sample_rate.max(1) as f64 * 2.0);
                let now = Instant::now();
                let from = s.playback_until.filter(|u| *u > now).unwrap_or(now);
                s.playback_until = Some(from + Duration::from_secs_f64(secs));
            }
            ("tts", FrameInner::System(SystemFrame::Interruption)) => {
                let mut s = self.state.lock().unwrap();
                s.reply_first_audio = None;
                s.reply_audio_bytes = 0;
                let now = Instant::now();
                let left = s.playback_until.take().filter(|u| *u > now).map(|u| (u - now).as_secs_f64());
                let t = self.now();
                match left {
                    Some(left) => {
                        s.events.push(json!({ "t": t, "event": "barge_in", "agent_audio_cut_s": (left * 100.0).round() / 100.0 }));
                        if let Some(last) = s.transcript.iter_mut().rev().find(|e| e["role"] == "agent") {
                            last["cut_off_by_caller"] = json!(true);
                        }
                    }
                    None => s.events.push(json!({ "t": t, "event": "caller_started_while_agent_quiet" })),
                }
            }
            ("tts", FrameInner::Control(ControlFrame::LLMFullResponseEnd)) => {
                let (end, remaining) = {
                    let mut s = self.state.lock().unwrap();
                    s.awaiting_since = None;
                    s.last_activity = Some(Instant::now());
                    let played = s.reply_first_audio.take().map(|t| t.elapsed().as_secs_f64()).unwrap_or(0.0);
                    let total = s.reply_audio_bytes as f64 / (self.out_rate as f64 * 2.0);
                    s.reply_audio_bytes = 0;
                    (s.end_requested, (total - played).max(0.0))
                };
                if end && !self.ending.swap(true, Ordering::SeqCst) {
                    // Plivo plays the queued goodbye in real time; hang up once it has.
                    let tx = self.push_tx.lock().unwrap().clone();
                    let t = self.now();
                    self.state.lock().unwrap().events.push(json!({ "t": t, "event": "agent_ends_call", "after_s": remaining + 0.7 }));
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_secs_f64(remaining + 0.7)).await;
                        if let Some(tx) = tx {
                            let _ = tx.send((Frame::end(), FrameDirection::Downstream)).await;
                        }
                    });
                }
            }
            _ => {}
        }
        processor.push_frame(frame, direction).await
    }
}

// ---------------------------------------------------------------------------
// The call
// ---------------------------------------------------------------------------

async fn await_start(socket: &mut WebSocket) -> Option<PlivoStart> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        match tokio::time::timeout_at(deadline, socket.recv()).await.ok()?? {
            Ok(Message::Text(t)) => {
                if let Some(s) = PlivoStart::parse(&t) {
                    return Some(s);
                }
            }
            Ok(Message::Close(_)) | Err(_) => return None,
            Ok(_) => {}
        }
    }
}

async fn handle_call(mut socket: WebSocket, app: Shared, sid: String, info: CallInfo) {
    app.active.fetch_add(1, Ordering::SeqCst);
    let t0 = Instant::now();
    let started_at = chrono::Local::now();
    let Some(start) = await_start(&mut socket).await else {
        log::warn!("[{sid}] no Plivo start event");
        app.active.fetch_sub(1, Ordering::SeqCst);
        return;
    };
    let call_uuid = if info.call_uuid.is_empty() { start.call_id.clone().unwrap_or_default() } else { info.call_uuid.clone() };
    log::info!("[{sid}] stream {} call {call_uuid}", start.stream_id);
    let creds = (!app.cfg.plivo_auth_id.is_empty()).then(|| PlivoCredentials {
        auth_id: app.cfg.plivo_auth_id.clone(),
        auth_token: app.cfg.plivo_auth_token.clone(),
        api_base: app.cfg.plivo_api_base.clone(),
    });
    // Hang-up is done explicitly below when the agent ends the call; when the
    // caller hangs up the stream is already gone.
    let serializer = PlivoFrameSerializer::from_start(start, None, PlivoInputParams { auto_hang_up: false, ..Default::default() });

    let silero = match SileroVadNative::new(PIPELINE_RATE) {
        Ok(v) => Arc::new(v),
        Err(e) => {
            log::error!("[{sid}] VAD init failed: {e}");
            app.active.fetch_sub(1, Ordering::SeqCst);
            return;
        }
    };
    let outbound = info.direction == "outbound";
    let state = Arc::new(Mutex::new(CallState {
        // Inbound: every caller turn counts. Outbound: none until the opening is spoken.
        opening_at: (!outbound).then_some(t0),
        last_activity: Some(Instant::now()),
        ..CallState::default()
    }));
    let (gate_tx, mut gate_rx) = mpsc::unbounded_channel::<GateMsg>();
    let window_ms = silero.num_frames_required() as f64 * 1000.0 / silero.sample_rate() as f64;
    let vad: Arc<dyn VadAnalyzer> = Arc::new(VadProbe { inner: silero, state: state.clone(), cfg: app.cfg.barge, window_ms, tx: gate_tx });
    let transport = WebSocketTransport::new(
        &format!("Plivo-{sid}"),
        WebSocketParams {
            transport: TransportParams {
                audio_in_enabled: true,
                audio_in_sample_rate: Some(PIPELINE_RATE),
                audio_in_channels: 1,
                audio_in_passthrough: true,
                audio_in_stream_on_start: true,
                audio_out_enabled: true,
                audio_out_sample_rate: Some(app.cfg.out_rate),
                audio_out_10ms_chunks: 2,
                vad_analyzer: Some(vad),
                vad_params: VadParams { confidence: 0.5, min_volume: 0.0, start_secs: 0.25, stop_secs: app.cfg.vad_stop_secs },
                ..TransportParams::default()
            },
        },
    );
    transport.set_serializer(Box::new(serializer));
    let playout = if app.cfg.audio_lead_ms > 0 {
        transport.set_pacing(PacingConfig {
            lead: Duration::from_millis(app.cfg.audio_lead_ms),
            prebuffer: Duration::from_millis(app.cfg.audio_prebuffer_ms),
            ..PacingConfig::default()
        })
    } else {
        transport.playout_stats()
    };
    state.lock().unwrap().playout = (app.cfg.audio_lead_ms > 0).then(|| playout.clone());

    let stt = if app.cfg.stt_provider == "soniox" {
        SonioxSttHandler::new(SonioxSttConfig {
            api_key: app.cfg.soniox_api_key.clone(),
            region: SonioxRegion::parse(&app.cfg.soniox_region),
            language_hints: app.cfg.stt_languages.split(',').map(|s| s.trim().to_string()).collect(),
            terms: app.cfg.stt_keyterms.clone(),
            ..Default::default()
        })
        .into_processor()
    } else {
        PlivoSttHandler::new(PlivoSttConfig {
            auth_id: app.cfg.stt_auth_id.clone(),
            auth_token: app.cfg.stt_auth_token.clone(),
            api_base: app.cfg.stt_base.clone(),
            languages: app.cfg.stt_languages.clone(),
            keyterms: app.cfg.stt_keyterms.clone(),
            // Interim text lets the barge-in gate tell a lone "haan" from a real interruption.
            interim_results: true,
            ..Default::default()
        })
        .into_processor()
    };

    let prompt = if info.prompt.is_empty() {
        app.prompt.replace("{owner}", &app.cfg.owner_name).replace("{caller}", &info.caller)
    } else {
        info.prompt.clone()
    };
    let context = shared_context(Some(prompt));
    let llm_handler = OpenAILLMHandler::new(OpenAILLMConfig {
        api_key: app.cfg.gemini_api_key.clone(),
        model: app.cfg.llm_model.clone(),
        base_url: app.cfg.llm_base_url.clone(),
        temperature: Some(0.6),
        reasoning_effort: Some("none".into()),
        hedge_after_ms: (app.cfg.llm_hedge_ms > 0).then_some(app.cfg.llm_hedge_ms),
        stall_timeout_ms: (app.cfg.llm_stall_ms > 0).then_some(app.cfg.llm_stall_ms),
        ..Default::default()
    });
    // Open the HTTPS connection now, so the first turn doesn't pay the handshake.
    tokio::spawn(llm_handler.warm_up());
    let llm = llm_handler.into_processor();

    let tts_cfg = SynthTtsConfig { voice: app.cfg.tts_voice.clone(), language: "hi".into(), sample_rate: app.cfg.out_rate, ..Default::default() };
    let mut vartaloop_stats = None;
    let tts = match (&app.tts, &app.vartaloop_cfg) {
        (Tts::Pocket(p), _) => SynthTtsHandler::with_shared(p.clone(), tts_cfg).into_processor(),
        (Tts::Vartaloop(v), Some(vc)) => match VartaloopSession::start(vc.clone()) {
            // One warm socket for the whole call; the next sentence is queued while one plays.
            Ok(session) => {
                vartaloop_stats = Some(session.stats_handle());
                SynthTtsHandler::new(session, SynthTtsConfig { prefetch: app.cfg.tts_prefetch, ..tts_cfg }).into_processor()
            }
            Err(e) => {
                log::warn!("[{sid}] Vartaloop session: {e}; one socket per sentence");
                SynthTtsHandler::with_shared(v.clone(), tts_cfg).into_processor()
            }
        },
        (Tts::Vartaloop(v), None) => SynthTtsHandler::with_shared(v.clone(), tts_cfg).into_processor(),
    };
    // Handles for pushing from outside the pipeline's own flow: fixed agent lines go out
    // from the LLM stage (so the llm tap strips [END] and records them, and the assistant
    // aggregator puts them in the context); filler audio goes out from the TTS stage.
    let llm_proc = llm.clone();
    let tts_proc = tts.clone();

    let push_slot: Arc<Mutex<Option<mpsc::Sender<(Frame, FrameDirection)>>>> = Arc::new(Mutex::new(None));
    let ending = Arc::new(AtomicBool::new(false));
    let tap = |role: &'static str| {
        FrameProcessor::new(
            &format!("tap-{role}"),
            Box::new(Tap {
                role,
                out_rate: app.cfg.out_rate,
                vad_stop_ms: (app.cfg.vad_stop_secs * 1000.0) as u64,
                barge: app.cfg.barge,
                t0,
                state: state.clone(),
                push_tx: push_slot.clone(),
                ending: ending.clone(),
            }),
            false,
        )
    };

    let stt_tap = tap("stt");
    let task = PipelineTask::new(
        vec![
            transport.input(),
            tap("in"),
            stt,
            stt_tap.clone(),
            LLMUserAggregator::new(context.clone()),
            llm,
            tap("llm"),
            LLMAssistantAggregator::new(context.clone()),
            tts,
            tap("tts"),
            transport.output(),
        ],
        // Interruptions are broadcast by the barge-in gate (stt tap and gate task), not by
        // the user aggregator on every VAD start.
        PipelineParams { allow_interruptions: false, ..PipelineParams::default() },
    );
    // The gate: a caller turn judged a real interruption cuts the agent (clearAudio via the
    // output transport) and its held words go on to the aggregator.
    let gate = {
        let state = state.clone();
        let stt_tap = stt_tap.clone();
        tokio::spawn(async move {
            while let Some(GateMsg::Accept { cut, held, held_text, run_ms, after_ms, why }) = gate_rx.recv().await {
                if cut {
                    let _ = stt_tap.broadcast_interruption().await;
                }
                {
                    let t = (t0.elapsed().as_secs_f64() * 100.0).round() / 100.0;
                    let mut s = state.lock().unwrap();
                    s.events.push(json!({ "t": t, "event": "barge_in_accepted", "cut_agent": cut, "why": why,
                        "speech_ms": run_ms.round(), "ms_after_vad_start": after_ms.round() }));
                    if !held_text.is_empty() {
                        s.turn_has_text = true;
                        s.transcript.push(json!({ "t": t, "role": "caller", "text": held_text, "segment": true }));
                    }
                }
                for f in held {
                    let _ = stt_tap.push_frame(f, FrameDirection::Downstream).await;
                }
            }
        })
    };
    let push_tx = task.push_sender();
    *push_slot.lock().unwrap() = Some(push_tx.clone());

    let started = Arc::new(AtomicBool::new(false));
    {
        let started = started.clone();
        task.add_on_pipeline_started(move |_| {
            started.store(true, Ordering::SeqCst);
            Box::pin(async {})
        });
    }
    // Inbound greeting: spoken as an assistant turn, so it lands in the context too.
    if !outbound {
        let push_tx = push_tx.clone();
        let greeting = app.cfg.greeting.clone();
        task.add_on_pipeline_started(move |_| {
            let push_tx = push_tx.clone();
            let greeting = greeting.clone();
            Box::pin(async move {
                for f in [Frame::llm_full_response_start(), Frame::llm_text(greeting), Frame::llm_full_response_end()] {
                    let _ = push_tx.send((f, FrameDirection::Downstream)).await;
                }
            })
        });
    }
    if app.fillers.lock().unwrap().is_empty() && app.cfg.filler_after_ms > 0 {
        // The TTS was not up when the server started: make the fillers for later calls.
        let app = app.clone();
        tokio::spawn(async move { render_fillers(&app).await });
    }
    // Hard cap on call length: a short goodbye, then the end 20 s later whatever happens.
    let cap = {
        let push_tx = push_tx.clone();
        let state = state.clone();
        let llm_proc = llm_proc.clone();
        let secs = app.cfg.max_call_seconds;
        let goodbye = format!("Maaf kijiye, samay khatam ho gaya hai. Main {} ko bata dungi. Dhanyavaad! {END_MARKER}", app.cfg.owner_name);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(secs)).await;
            let t = t0.elapsed().as_secs_f64();
            {
                let mut s = state.lock().unwrap();
                s.events.push(json!({ "t": t, "event": "max_duration" }));
                s.end_hint = Some("max_duration");
                s.awaiting_since = Some(Instant::now());
            }
            let _ = llm_proc.broadcast_interruption().await;
            say(&llm_proc, goodbye).await;
            tokio::time::sleep(Duration::from_secs(20)).await;
            let _ = push_tx.send((Frame::end(), FrameDirection::Downstream)).await;
        })
    };
    // Watchdog: the outbound opening, silence prompts and the slow-LLM filler.
    let watchdog = {
        let state = state.clone();
        let ending = ending.clone();
        let started = started.clone();
        let app = app.clone();
        let opening = info.opening.clone();
        tokio::spawn(async move {
            let cfg = &app.cfg;
            let silence = Duration::from_secs_f64(cfg.silence_prompt_seconds.max(0.0));
            let filler_after = Duration::from_millis(cfg.filler_after_ms);
            let mut started_at: Option<Instant> = None;
            let mut opening_sent = !outbound;
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                if !started.load(Ordering::SeqCst) {
                    continue;
                }
                let st = *started_at.get_or_insert_with(Instant::now);
                let now = Instant::now();
                let t = (t0.elapsed().as_secs_f64() * 100.0).round() / 100.0;
                if ending.load(Ordering::SeqCst) {
                    continue;
                }
                // 1. Outbound opening: let the callee say "hello" first (or 2.5 s), then speak.
                if !opening_sent {
                    let go = {
                        let s = state.lock().unwrap();
                        let callee_done = s.caller_spoke && !s.caller_speaking && s.last_activity.is_some_and(|a| a.elapsed() > Duration::from_millis(400));
                        callee_done || st.elapsed() > Duration::from_millis(2500)
                    };
                    if go {
                        {
                            let mut s = state.lock().unwrap();
                            s.opening_at = Some(now);
                            s.awaiting_since = Some(now);
                            s.last_activity = Some(now);
                            s.events.push(json!({ "t": t, "event": "outbound_opening" }));
                        }
                        say(&llm_proc, opening.clone()).await;
                        opening_sent = true;
                    }
                    continue;
                }
                // 2. Filler: the caller's turn closed, no reply audio yet after FILLER_AFTER_MS.
                let filler = {
                    let mut s = state.lock().unwrap();
                    let due = cfg.filler_after_ms > 0
                        && s.turn_seq > s.audio_seq
                        && s.turn_seq > s.filler_seq
                        && !s.caller_speaking
                        && s.turn_end_at.is_some_and(|e| e.elapsed() >= filler_after);
                    if due {
                        s.filler_seq = s.turn_seq;
                        let clips = app.fillers.lock().unwrap();
                        let clip = (!clips.is_empty()).then(|| clips[(s.turn_seq as usize) % clips.len()].clone());
                        let ms = s.turn_end_at.map(|e| e.elapsed().as_millis() as u64).unwrap_or(0);
                        s.events.push(json!({ "t": t, "event": "filler", "ms_after_turn_end": ms, "played": clip.is_some() }));
                        clip
                    } else {
                        None
                    }
                };
                if let Some(clip) = filler {
                    let mut a = AudioRawData::new(clip, app.cfg.out_rate, 1);
                    a.transport_source = Some(FILLER_TAG.into());
                    let _ = tts_proc.push_frame(Frame::output_audio_raw(a), FrameDirection::Downstream).await;
                    continue;
                }
                // 3. Silence: nobody has said anything for SILENCE_PROMPT_SECONDS.
                if silence.is_zero() {
                    continue;
                }
                let line = {
                    let mut s = state.lock().unwrap();
                    let playing = s.playback_until.is_some_and(|u| u > now);
                    let awaiting = s.awaiting_since.is_some_and(|a| a.elapsed() < Duration::from_secs(15));
                    let quiet_from = match (s.last_activity, s.playback_until) {
                        (Some(a), Some(p)) => a.max(p),
                        (a, p) => a.or(p).unwrap_or(st),
                    };
                    if s.caller_speaking || playing || awaiting || now.saturating_duration_since(quiet_from) < silence {
                        None
                    } else {
                        s.silence_prompts += 1;
                        s.awaiting_since = Some(now);
                        s.last_activity = Some(now);
                        let n = s.silence_prompts;
                        s.events.push(json!({ "t": t, "event": "silence_prompt", "n": n }));
                        if n > cfg.silence_prompts_before_hangup {
                            s.end_hint = Some("silence");
                            Some(format!("Lagta hai line par koi nahi hai. Main call band kar rahi hoon. {END_MARKER}"))
                        } else {
                            Some(SILENCE_LINE.to_string())
                        }
                    }
                };
                if let Some(line) = line {
                    say(&llm_proc, line).await;
                }
            }
        })
    };

    let socket_fut = transport.run_socket(socket, push_tx);
    let task_fut = async {
        if let Err(e) = task.run(system_clock(), None).await {
            log::error!("[{sid}] pipeline error: {e}");
        }
    };
    tokio::pin!(socket_fut, task_fut);
    let end_reason = tokio::select! {
        _ = &mut socket_fut => {
            let _ = tokio::time::timeout(Duration::from_secs(5), &mut task_fut).await;
            "remote_hangup"
        }
        _ = &mut task_fut => {
            if let (Some(c), false) = (creds.as_ref(), call_uuid.is_empty()) {
                plivo_hang_up(c, &call_uuid).await;
            }
            let hint = state.lock().unwrap().end_hint;
            if ending.load(Ordering::SeqCst) { hint.unwrap_or("agent_hangup") } else { hint.unwrap_or("max_duration_or_pipeline_end") }
        }
    };
    watchdog.abort();
    cap.abort();
    gate.abort();
    app.active.fetch_sub(1, Ordering::SeqCst);

    let (transcript, events) = {
        let s = state.lock().unwrap();
        (s.transcript.clone(), s.events.clone())
    };
    let outcome = summarise(&app, &info, &transcript).await;
    let record = json!({
        "engine": "rustvani",
        "session": sid,
        "direction": info.direction,
        "persona": info.persona,
        "call_uuid": call_uuid,
        "caller": info.caller,
        "to": info.to,
        "goal": info.goal,
        "info": info.info,
        "started_at": started_at.to_rfc3339(),
        "duration_s": (t0.elapsed().as_secs_f64() * 10.0).round() / 10.0,
        "end_reason": end_reason,
        "stt": app.cfg.stt_provider,
        "tts": app.cfg.tts_provider,
        "llm": app.cfg.llm_model,
        "outcome": outcome,
        "barge_in": app.cfg.barge.json(),
        "audio": playout_json(&playout.lock().unwrap(), app.cfg.audio_lead_ms, app.cfg.audio_prebuffer_ms),
        "vartaloop_session": vartaloop_stats.map(|v| { let v = v.lock().unwrap(); json!({ "connects_ms": v.connects_ms, "cancels": v.cancels, "utterances": v.utterances, "errors": v.errors }) }),
        "latency": latency_summary(&events),
        "transcript": transcript,
        "events": events,
    });
    let _ = std::fs::create_dir_all(&app.cfg.calls_dir);
    let path = app.cfg.calls_dir.join(format!("{}-{}-{sid}.json", started_at.format("%Y%m%d-%H%M%S"), info.direction));
    match std::fs::write(&path, serde_json::to_string_pretty(&record).unwrap_or_default()) {
        Ok(_) => {
            log::info!("[{sid}] call saved: {} ({end_reason})", path.display());
            app.done.lock().unwrap().insert(sid.clone(), path);
        }
        Err(e) => log::error!("[{sid}] could not save call record: {e}"),
    }
}

fn playout_json(p: &PlayoutStats, lead_ms: u64, prebuffer_ms: u64) -> Value {
    json!({
        "paced": lead_ms > 0, "lead_ms": lead_ms, "prebuffer_ms": prebuffer_ms,
        "audio_sent_ms": p.audio_sent_ms, "utterance_starts": p.starts,
        "underruns": p.underrun_gaps_ms.len(), "underrun_gaps_ms": p.underrun_gaps_ms,
        "interruptions": p.interruptions, "flushed_ms": p.flushed_ms, "max_ahead_ms": p.max_ahead_ms,
    })
}

/// Median and max of each stage over the call's turns.
fn latency_summary(events: &[Value]) -> Value {
    let keys = ["vad_stop_to_stt_final_ms", "stt_final_to_llm_first_token_ms", "llm_first_token_to_tts_audio_ms", "vad_stop_to_tts_audio_ms"];
    let mut out = serde_json::Map::new();
    for k in keys {
        let mut v: Vec<u64> = events.iter().filter(|e| e["event"] == "turn_timing").filter_map(|e| e[k].as_u64()).collect();
        v.sort_unstable();
        if !v.is_empty() {
            out.insert(k.to_string(), json!({ "median": v[v.len() / 2], "max": v[v.len() - 1], "n": v.len() }));
        }
    }
    Value::Object(out)
}

/// Pushes a fixed agent line (start, text, end) downstream from `proc`.
async fn say(proc: &FrameProcessor, text: String) {
    for f in [Frame::llm_full_response_start(), Frame::llm_text(text), Frame::llm_full_response_end()] {
        let _ = proc.push_frame(f, FrameDirection::Downstream).await;
    }
}

/// After hang-up: one LLM call that writes the outcome (same shape as the Python agent's).
async fn summarise(app: &App, info: &CallInfo, transcript: &[Value]) -> Value {
    if !transcript.iter().any(|e| e["role"] == "caller" && !e["text"].as_str().unwrap_or("").trim().is_empty()) {
        return json!({});
    }
    let talk: String = transcript
        .iter()
        .filter(|e| e["segment"] != true || e["role"] != "caller")
        .map(|e| format!("{}: {}", e["role"].as_str().unwrap_or("?"), e["text"].as_str().unwrap_or("")))
        .collect::<Vec<_>>()
        .join("\n");
    let goal = if info.goal.is_empty() { "(inbound call)".to_string() } else { info.goal.clone() };
    let prompt = format!(
        "Direction: {}\nGoal: {goal}\n\nTranscript:\n{talk}\n\n\
         Return {{\"summary\": \"2 short English sentences\", \"goal_achieved\": true|false|null, \
         \"caller_name\": \"\", \"message_for_owner\": \"\", \"follow_up\": \"\"}}",
        info.direction
    );
    match llm_complete(app, "You summarise phone calls for the owner. Reply with JSON only, no code fences.", &prompt, 400).await {
        Ok(t) => extract_json(&t).unwrap_or_else(|| json!({ "summary_error": "reply was not JSON", "raw": truncate(&t, 300) })),
        Err(e) => json!({ "summary_error": e }),
    }
}

/// Pre-makes the filler clips ("Hmm." etc.) with the call TTS, at TTS_RATE.
async fn render_fillers(app: &App) {
    let mut out = Vec::new();
    for text in &app.cfg.filler_texts {
        let r = match &app.tts {
            Tts::Pocket(p) => p.synthesize(text, "hi", &app.cfg.tts_voice, 1.0, app.cfg.out_rate).await,
            Tts::Vartaloop(v) => v.synthesize(text, "hi", &app.cfg.tts_voice, 1.0, app.cfg.out_rate).await,
        };
        let want = app.cfg.out_rate;
        match r {
            Ok(pcm) if pcm.rate == want && pcm.channels == 1 && !pcm.samples.is_empty() => out.push(pcm.samples),
            Ok(pcm) => log::warn!("filler {text:?}: got {} Hz/{} ch, need {want} Hz mono; skipped", pcm.rate, pcm.channels),
            Err(e) => log::warn!("filler {text:?}: {e}"),
        }
    }
    if !out.is_empty() {
        log::info!("{} filler clips ready", out.len());
        *app.fillers.lock().unwrap() = out;
    }
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).format_timestamp_millis().init();
    let cfg = Config::from_env();
    if cfg.public_base_url.is_empty() {
        log::warn!("PUBLIC_BASE_URL is not set: signature checks will fail for every Plivo request");
    }
    let prompt = std::fs::read_to_string(&cfg.prompt_file)
        .unwrap_or_else(|e| panic!("cannot read PROMPT_FILE {}: {e}", cfg.prompt_file.display()));
    let mut vartaloop_cfg = None;
    let tts = if cfg.tts_provider == "vartaloop" {
        let vc = VartaloopTtsConfig {
            api_key: cfg.vartaloop_api_key.clone(),
            url: cfg.vartaloop_url.clone(),
            voice: if cfg.tts_voice.is_empty() { "saanvi".into() } else { cfg.tts_voice.clone() },
            sample_rate: cfg.out_rate,
            digits: Some(cfg.tts_digits.clone()).filter(|d| !d.is_empty()),
            ..Default::default()
        };
        let v = VartaloopTts::new(vc.clone()).expect("VARTALOOP_API_KEY is required for TTS_PROVIDER=vartaloop");
        vartaloop_cfg = Some(vc);
        Tts::Vartaloop(Arc::new(v))
    } else {
        let p = PocketTts::new(PocketTtsConfig {
            base_url: cfg.pocket_url.clone(),
            voice: if cfg.tts_voice.is_empty() { "alba".into() } else { cfg.tts_voice.clone() },
            sample_rate: TTS_RATE,
        });
        match p.health().await {
            Ok(h) => {
                log::info!("Pocket bridge: {h}");
                if h["sample_rate"].as_u64() != Some(TTS_RATE as u64) {
                    panic!("Pocket bridge sample rate {} != {TTS_RATE}", h["sample_rate"]);
                }
            }
            Err(e) => log::warn!("{e} (start bridge/pocket_bridge.py)"),
        }
        Tts::Pocket(Arc::new(p))
    };
    let addr = format!("{}:{}", cfg.host, cfg.port);
    log::info!(
        "plivo_voice_server on {addr}: STT {}, LLM {}, TTS {} at {} Hz, barge-in {}, audio lead {} ms, public URL {}",
        cfg.stt_provider,
        cfg.llm_model,
        cfg.tts_provider,
        cfg.out_rate,
        cfg.barge.level,
        cfg.audio_lead_ms,
        if cfg.public_base_url.is_empty() { "NOT set" } else { &cfg.public_base_url }
    );
    if !cfg.plivo_number.is_empty() && !cfg.outbound_prefixes.iter().any(|p| cfg.plivo_number.trim_start_matches('+').starts_with(p.trim_start_matches('+'))) {
        log::warn!("PLIVO_NUMBER is not in OUTBOUND_COUNTRY_PREFIXES: Plivo India needs a rented India number as caller ID");
    }
    if cfg.control_token.is_empty() {
        log::warn!("CONTROL_TOKEN is not set: POST /call refuses every request");
    }
    let app: Shared = Arc::new(App {
        cfg,
        pending: Mutex::new(HashMap::new()),
        active: AtomicUsize::new(0),
        tts,
        prompt,
        outbound_times: Mutex::new(VecDeque::new()),
        done: Mutex::new(HashMap::new()),
        fillers: Mutex::new(Vec::new()),
        http: reqwest::Client::new(),
        vartaloop_cfg,
    });
    if app.cfg.filler_after_ms > 0 {
        render_fillers(&app).await;
    }
    let router = Router::new()
        .route("/plivo/answer", get(answer).post(answer))
        .route("/plivo/answer/:sid", get(answer_outbound).post(answer_outbound))
        .route("/call", rustvani::axum::routing::post(place_call))
        .route("/calls/:sid", get(call_status))
        .route("/plivo/hangup", get(plivo_event).post(plivo_event))
        .route("/plivo/stream-status", get(plivo_event).post(plivo_event))
        .route("/plivo/ws/:sid", get(stream))
        .route("/health", get(health))
        .with_state(app);
    let listener = tokio::net::TcpListener::bind(&addr).await.expect("bind");
    rustvani::axum::serve(listener, router).await.expect("serve");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marker_prefix_is_held() {
        assert_eq!(hold_marker_prefix("bye ["), ("bye ".into(), "[".into()));
        assert_eq!(hold_marker_prefix("bye [EN"), ("bye ".into(), "[EN".into()));
        assert_eq!(hold_marker_prefix("bye"), ("bye".into(), String::new()));
        assert_eq!(hold_marker_prefix("a [b"), ("a [b".into(), String::new()));
    }

    #[test]
    fn e164() {
        assert!(valid_e164("+919812345678"));
        assert!(valid_e164("+14155550100"));
        assert!(!valid_e164("919812345678"));
        assert!(!valid_e164("+0912345678"));
        assert!(!valid_e164("+91 98123 45678"));
        assert!(!valid_e164("+9112"));
        assert!(!valid_e164("+9198123456789012"));
    }

    #[test]
    fn hours_window() {
        let m = |h: u32, mi: u32| h * 60 + mi;
        assert!(within_hours("09:00-21:00", m(9, 0)));
        assert!(within_hours("09:00-21:00", m(20, 59)));
        assert!(!within_hours("09:00-21:00", m(21, 0)));
        assert!(!within_hours("09:00-21:00", m(8, 59)));
        assert!(within_hours("22:00-06:00", m(23, 0)));
        assert!(within_hours("22:00-06:00", m(5, 0)));
        assert!(!within_hours("22:00-06:00", m(12, 0)));
        assert!(within_hours("00:00-24:00", m(23, 59)));
        assert!(!within_hours("nonsense", m(12, 0)));
        assert!(!within_hours("09:00-25:00", m(12, 0)));
    }

    #[test]
    fn token_compare() {
        assert!(ct_eq(b"abc", b"abc"));
        assert!(!ct_eq(b"abc", b"abd"));
        assert!(!ct_eq(b"", b"abc"));
    }

    #[test]
    fn json_in_reply() {
        assert_eq!(extract_json("```json\n{\"a\": 1}\n```").unwrap()["a"], 1);
        assert!(extract_json("no json here").is_none());
    }

    #[test]
    fn prompt_fill() {
        let p = fill_prompt("{owner} calls {to}: {goal} / {info}", "Adi", "", "+911", "say hi", "");
        assert_eq!(p, "Adi calls +911: say hi / (nothing beyond the goal)");
        // a goal mentioning a placeholder stays literal
        assert_eq!(fill_prompt("{goal}", "Adi", "", "", "ask {owner}", ""), "ask {owner}");
    }
}
