//! Soniox real-time speech-to-text (`stt-rt-v6`), on the shared STT core.
//!
//! Wire protocol (docs.soniox.com/stt/rt, read Dec 2026):
//!
//! - Connect `wss://stt-rt[.in|.eu].soniox.com/transcribe-websocket` with
//!   `Authorization: Bearer <api key>` (the older `api_key`-in-config method is
//!   being switched off on 15 Jan 2027, so it is not used).
//! - First message: a JSON config (model, `audio_format`, `sample_rate`,
//!   `num_channels`, `language_hints`, …). Then raw binary audio.
//! - Responses carry `tokens: [{text, is_final, language?, start_ms, end_ms}]`.
//!   Non-final tokens are re-sent and may change; final tokens are sent once.
//! - `{"type":"finalize"}` finalizes everything heard so far; the reply ends with
//!   a `<fin>` token. Endpoint detection (if enabled) marks its turn end with an
//!   `<end>` token instead.
//! - `{"type":"keepalive"}` at least every 20 s while no audio flows (the core's
//!   audio gating sends nothing between turns, so this matters).
//! - An empty text frame ends the stream; the server answers `finished: true`.
//! - Errors: `{"error_code": 4xx/5xx, "error_message": "..."}`.
//!
//! Mapping onto the core: local VAD owns turns. On VAD stop the core sends
//! `finalize`; the response holding `<fin>` (or `<end>`) is the closing
//! [`SttEvent::Final`]. Final tokens that arrive in any other response are
//! [`SttEvent::Segment`]s, because Soniox sends each final token only once and a
//! stateless provider must hand them on as they come; the gate holds segments
//! that arrive while a stop is pending and bundles them onto it.

use std::time::Duration;

use serde::Deserialize;
use serde_json::json;

use crate::frames::FrameProcessor;

use super::core::{AudioSpec, Handshake, InterimPolicy, Outgoing, SttCoreConfig, SttEvent, SttProvider, SttService, WsMessage};

/// Data-residency region of the Soniox project the API key belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SonioxRegion {
    Us,
    #[default]
    India,
    Eu,
}

impl SonioxRegion {
    pub fn host(&self) -> &'static str {
        match self {
            SonioxRegion::Us => "stt-rt.soniox.com",
            SonioxRegion::India => "stt-rt.in.soniox.com",
            SonioxRegion::Eu => "stt-rt.eu.soniox.com",
        }
    }

    pub fn parse(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "us" => SonioxRegion::Us,
            "eu" => SonioxRegion::Eu,
            _ => SonioxRegion::India,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SonioxSttConfig {
    pub api_key: String,
    pub region: SonioxRegion,
    pub model: String,
    /// Sent as `pcm_s16le` at this rate. Phone audio carries nothing above
    /// 4 kHz, so 8 kHz halves the upload without losing anything.
    pub sample_rate: u32,
    pub language_hints: Vec<String>,
    pub enable_language_identification: bool,
    /// Soniox's own endpoint detector. Off by default: local VAD + `finalize`
    /// owns turns in rustvani. If on, its `<end>` also closes a turn.
    pub enable_endpoint_detection: bool,
    pub max_endpoint_delay_ms: u32,
    /// Words to bias towards (`context.terms`): names, places, products.
    pub terms: Vec<String>,
    /// Push partials downstream for live captions.
    pub interim_results: bool,

    // Core settings.
    pub noise_reduction: bool,
    pub agc: bool,
    pub audio_gating: bool,
    pub pre_roll_ms: u32,
    pub stop_release_timeout_ms: u64,
}

impl Default for SonioxSttConfig {
    fn default() -> Self {
        Self {
            api_key: String::new(),
            region: SonioxRegion::India,
            model: "stt-rt-v6".into(),
            sample_rate: 8_000,
            language_hints: vec!["hi".into(), "en".into()],
            enable_language_identification: true,
            enable_endpoint_detection: false,
            max_endpoint_delay_ms: 1200,
            terms: Vec::new(),
            interim_results: false,
            noise_reduction: false, // phone audio is already band-limited; RNNoise at 8 kHz adds little
            agc: true,
            audio_gating: true,
            pre_roll_ms: 500,
            stop_release_timeout_ms: 1_500,
        }
    }
}

impl SonioxSttConfig {
    pub fn split(self) -> (SttCoreConfig, SonioxProvider) {
        let core = SttCoreConfig {
            sample_rate: self.sample_rate,
            noise_reduction: self.noise_reduction,
            agc: self.agc,
            audio_gating: self.audio_gating,
            pre_roll_ms: self.pre_roll_ms,
            stop_release_timeout_ms: self.stop_release_timeout_ms,
            interim_policy: if self.interim_results { InterimPolicy::Emit } else { InterimPolicy::Drop },
            ..SttCoreConfig::default()
        };
        let audio = AudioSpec::new(self.sample_rate, "pcm_s16le");
        (core, SonioxProvider { config: self, audio })
    }
}

pub struct SonioxProvider {
    config: SonioxSttConfig,
    audio: AudioSpec,
}

impl SonioxProvider {
    /// The start request sent as the first message.
    pub fn start_request(&self) -> serde_json::Value {
        let c = &self.config;
        let mut cfg = json!({
            "model": c.model,
            "audio_format": "pcm_s16le",
            "sample_rate": c.sample_rate,
            "num_channels": 1,
            "language_hints": c.language_hints,
            "enable_language_identification": c.enable_language_identification,
            "enable_endpoint_detection": c.enable_endpoint_detection,
        });
        if c.enable_endpoint_detection {
            cfg["max_endpoint_delay_ms"] = json!(c.max_endpoint_delay_ms.clamp(500, 3000));
        }
        if !c.terms.is_empty() {
            cfg["context"] = json!({ "terms": c.terms });
        }
        cfg
    }
}

#[derive(Debug, Deserialize)]
struct Token {
    text: String,
    #[serde(default)]
    is_final: bool,
    #[serde(default)]
    language: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Response {
    #[serde(default)]
    tokens: Vec<Token>,
    #[serde(default)]
    finished: bool,
    #[serde(default)]
    error_code: Option<serde_json::Value>,
    #[serde(default)]
    error_message: Option<String>,
    #[serde(default, rename = "type")]
    kind: Option<String>,
}

const FIN: &str = "<fin>";
const END: &str = "<end>";

/// The language most of the final tokens were in.
fn majority_language<'a>(tokens: impl Iterator<Item = &'a Token>) -> Option<String> {
    let mut counts: Vec<(String, usize)> = Vec::new();
    for t in tokens {
        if let Some(l) = &t.language {
            if t.text.trim().is_empty() {
                continue;
            }
            match counts.iter_mut().find(|(k, _)| k == l) {
                Some(e) => e.1 += 1,
                None => counts.push((l.clone(), 1)),
            }
        }
    }
    counts.into_iter().max_by_key(|(_, n)| *n).map(|(l, _)| l)
}

impl SttProvider for SonioxProvider {
    fn name(&self) -> &'static str {
        "soniox"
    }

    fn audio(&self) -> &AudioSpec {
        &self.audio
    }

    fn handshake(&self) -> Handshake {
        Handshake::new(format!("wss://{}/transcribe-websocket", self.config.region.host()))
            .header("Authorization", format!("Bearer {}", self.config.api_key))
    }

    fn on_connected(&self) -> Vec<Outgoing> {
        vec![Outgoing::Text(self.start_request().to_string())]
    }

    fn encode_audio(&self, pcm_le: &[u8]) -> Outgoing {
        Outgoing::Binary(pcm_le.to_vec())
    }

    fn finalize_msg(&self) -> Option<Outgoing> {
        Some(Outgoing::Text(r#"{"type":"finalize"}"#.into()))
    }

    fn close_msg(&self) -> Option<Outgoing> {
        // An empty TEXT frame ends the stream (an empty binary one does not).
        Some(Outgoing::Text(String::new()))
    }

    fn keepalive(&self) -> Option<(Duration, Outgoing)> {
        Some((Duration::from_secs(5), Outgoing::Text(r#"{"type":"keepalive"}"#.into())))
    }

    fn parse(&self, msg: WsMessage<'_>) -> SttEvent {
        let WsMessage::Text(text) = msg else { return SttEvent::Ignore };
        let r: Response = match serde_json::from_str(text) {
            Ok(r) => r,
            Err(e) => return SttEvent::Error(format!("unparseable message ({e})")),
        };
        if let Some(code) = r.error_code {
            return SttEvent::Error(format!("{code}: {}", r.error_message.unwrap_or_default()));
        }
        if r.finished || r.kind.as_deref() == Some("pong") {
            return SttEvent::Ignore;
        }

        let closes = r.tokens.iter().any(|t| t.text == FIN || t.text == END);
        let is_marker = |t: &Token| t.text == FIN || t.text == END;
        let finals: String = r.tokens.iter().filter(|t| t.is_final && !is_marker(t)).map(|t| t.text.as_str()).collect();
        let language = majority_language(r.tokens.iter().filter(|t| t.is_final && !is_marker(t)));

        if closes {
            return SttEvent::Final { text: finals, language, audio_ms: None };
        }
        if !finals.trim().is_empty() {
            return SttEvent::Segment { text: finals, language };
        }
        let partial: String = r.tokens.iter().filter(|t| !t.is_final).map(|t| t.text.as_str()).collect();
        if !partial.trim().is_empty() {
            let language = majority_language(r.tokens.iter().filter(|t| !t.is_final));
            return SttEvent::Partial { text: partial, language };
        }
        SttEvent::Ignore
    }
}

/// Soniox STT as a pipeline processor.
pub struct SonioxSttHandler {
    service: SttService<SonioxProvider>,
}

impl SonioxSttHandler {
    pub fn new(config: SonioxSttConfig) -> Self {
        let (core, provider) = config.split();
        Self { service: SttService::new(provider, core) }
    }

    pub fn with_billing(mut self, billing: std::sync::Arc<dyn crate::billing::BillingCollector>) -> Self {
        self.service = self.service.with_billing(billing);
        self
    }

    pub fn into_processor(self) -> FrameProcessor {
        self.service.into_processor()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p() -> SonioxProvider {
        SonioxSttConfig { api_key: "k".into(), ..Default::default() }.split().1
    }

    fn parse(s: &str) -> SttEvent {
        p().parse(WsMessage::Text(s))
    }

    #[test]
    fn handshake_uses_bearer_auth_and_region_host() {
        let h = p().handshake();
        assert_eq!(h.url, "wss://stt-rt.in.soniox.com/transcribe-websocket");
        assert_eq!(h.headers, vec![("Authorization".to_string(), "Bearer k".to_string())]);
        let us = SonioxSttConfig { region: SonioxRegion::parse("us"), ..Default::default() }.split().1;
        assert!(us.handshake().url.starts_with("wss://stt-rt.soniox.com/"));
    }

    #[test]
    fn start_request_has_no_api_key_and_declares_raw_pcm() {
        let v = p().start_request();
        assert!(v.get("api_key").is_none());
        assert_eq!(v["model"], "stt-rt-v6");
        assert_eq!(v["audio_format"], "pcm_s16le");
        assert_eq!(v["sample_rate"], 8000);
        assert_eq!(v["num_channels"], 1);
        assert_eq!(v["language_hints"], json!(["hi", "en"]));
        assert_eq!(v["enable_endpoint_detection"], false);
        assert!(v.get("max_endpoint_delay_ms").is_none());
        let with = SonioxSttConfig { enable_endpoint_detection: true, terms: vec!["Adi".into()], ..Default::default() }
            .split()
            .1
            .start_request();
        assert_eq!(with["max_endpoint_delay_ms"], 1200);
        assert_eq!(with["context"]["terms"], json!(["Adi"]));
    }

    #[test]
    fn control_messages() {
        let p = p();
        assert_eq!(p.finalize_msg(), Some(Outgoing::Text(r#"{"type":"finalize"}"#.into())));
        assert_eq!(p.close_msg(), Some(Outgoing::Text(String::new())));
        let (every, msg) = p.keepalive().unwrap();
        assert!(every < Duration::from_secs(20));
        assert_eq!(msg, Outgoing::Text(r#"{"type":"keepalive"}"#.into()));
        assert_eq!(p.encode_audio(&[1, 2]), Outgoing::Binary(vec![1, 2]));
    }

    #[test]
    fn non_final_tokens_are_partials() {
        let e = parse(r#"{"tokens":[{"text":"How","is_final":false},{"text":" are","is_final":false}],"final_audio_proc_ms":0,"total_audio_proc_ms":300}"#);
        assert_eq!(e, SttEvent::Partial { text: "How are".into(), language: None });
    }

    #[test]
    fn final_tokens_without_a_marker_are_segments() {
        let e = parse(r#"{"tokens":[{"text":"Adi","is_final":true,"language":"hi"},{"text":" se","is_final":true,"language":"hi"},{"text":" baat","is_final":false}]}"#);
        assert_eq!(e, SttEvent::Segment { text: "Adi se".into(), language: Some("hi".into()) });
    }

    #[test]
    fn fin_closes_the_turn_with_the_final_text() {
        let e = parse(r#"{"tokens":[{"text":" ho","is_final":true,"language":"hi"},{"text":" sakti","is_final":true,"language":"hi"},{"text":" hai?","is_final":true,"language":"hi"},{"text":"<fin>","is_final":true}]}"#);
        assert_eq!(e, SttEvent::Final { text: " ho sakti hai?".into(), language: Some("hi".into()), audio_ms: None });
        let empty = parse(r#"{"tokens":[{"text":"<fin>","is_final":true}]}"#);
        assert_eq!(empty, SttEvent::Final { text: String::new(), language: None, audio_ms: None });
        let end = parse(r#"{"tokens":[{"text":"ok","is_final":true,"language":"en"},{"text":"<end>","is_final":true}]}"#);
        assert!(matches!(end, SttEvent::Final { ref text, .. } if text == "ok"));
    }

    #[test]
    fn mixed_language_picks_the_majority() {
        let e = parse(r#"{"tokens":[{"text":"meeting","is_final":true,"language":"en"},{"text":" kal","is_final":true,"language":"hi"},{"text":" hai","is_final":true,"language":"hi"},{"text":"<fin>","is_final":true}]}"#);
        assert!(matches!(e, SttEvent::Final { language: Some(ref l), .. } if l == "hi"));
    }

    #[test]
    fn errors_finished_and_pong() {
        assert_eq!(
            parse(r#"{"error_code":401,"error_message":"Invalid API key."}"#),
            SttEvent::Error("401: Invalid API key.".into())
        );
        assert_eq!(parse(r#"{"tokens":[],"finished":true}"#), SttEvent::Ignore);
        assert_eq!(parse(r#"{"type":"pong","id":7}"#), SttEvent::Ignore);
        assert_eq!(parse(r#"{"tokens":[]}"#), SttEvent::Ignore);
        assert!(matches!(parse("nope"), SttEvent::Error(_)));
        assert_eq!(p().parse(WsMessage::Binary(&[0])), SttEvent::Ignore);
    }
}
