//! Plivo's real-time speech-to-text (`mayna-v1`), on the shared STT core.
//!
//! Wire protocol (plivo.com/docs/models/speech-to-text/api/realtime, read Dec 2026):
//!
//! - `wss://api.plivo.com/v1/Account/{auth_id}/STT/Realtime/?model=mayna-v1&…`
//!   with `Authorization: Basic base64(auth_id:auth_token)`.
//! - Binary audio frames, 20–100 ms each, in the `encoding`/`sample_rate` set in
//!   the URL (`linear16` here: the core hands over PCM).
//! - Control: `{"type":"KeepAlive"}` (the stream closes after ~10 s with no
//!   audio and no message; KeepAlive also pauses billing until audio resumes),
//!   `{"type":"Finalize"}` (always answered by a `Results` with
//!   `from_finalize: true`), `{"type":"CloseStream"}`.
//! - Received: `Results` (Deepgram-shaped: `is_final`, `speech_final`,
//!   `from_finalize`, `channel.alternatives[0].transcript`, `languages`),
//!   `SpeechStarted`/`SpeechStopped`, `UtteranceEnd`, `Metadata`, `error`.
//!
//! Mapping: interim → `Partial`; a final answering our `Finalize` → `Final`
//! (closes the turn); any other final → `Segment` (local VAD owns turns; the
//! gate bundles late segments onto the pending stop).

use std::time::Duration;

use base64::Engine;
use serde::Deserialize;

use crate::frames::FrameProcessor;

use super::core::util::percent_encode;
use super::core::{AudioSpec, Handshake, InterimPolicy, Outgoing, SttCoreConfig, SttEvent, SttProvider, SttService, WsMessage};

#[derive(Debug, Clone)]
pub struct PlivoSttConfig {
    pub auth_id: String,
    pub auth_token: String,
    pub api_base: String,
    pub model: String,
    /// A language code (`hi`, `en`, …) or `multi` with [`Self::languages`].
    pub language: String,
    /// With `language = "multi"`: up to 4 codes, e.g. `hi,en`.
    pub languages: String,
    /// Words to expect (names, places).
    pub keyterms: Vec<String>,
    /// Sent as `linear16` at this rate.
    pub sample_rate: u32,
    /// Plivo's own phrase endpointing in ms (96–192). `None` sends `false`:
    /// phrases then end only at our `Finalize`.
    pub endpointing_ms: Option<u32>,
    pub interim_results: bool,

    pub noise_reduction: bool,
    pub agc: bool,
    pub audio_gating: bool,
    pub pre_roll_ms: u32,
    pub stop_release_timeout_ms: u64,
}

impl Default for PlivoSttConfig {
    fn default() -> Self {
        Self {
            auth_id: String::new(),
            auth_token: String::new(),
            api_base: "wss://api.plivo.com".into(),
            model: "mayna-v1".into(),
            language: "multi".into(),
            languages: "hi,en".into(),
            keyterms: Vec::new(),
            sample_rate: 8_000,
            endpointing_ms: Some(192),
            interim_results: false,
            noise_reduction: false,
            agc: true,
            audio_gating: true,
            pre_roll_ms: 500,
            stop_release_timeout_ms: 1_500,
        }
    }
}

impl PlivoSttConfig {
    pub fn split(self) -> (SttCoreConfig, PlivoSttProvider) {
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
        let audio = AudioSpec::new(self.sample_rate, "linear16");
        (core, PlivoSttProvider { config: self, audio })
    }
}

pub struct PlivoSttProvider {
    config: PlivoSttConfig,
    audio: AudioSpec,
}

impl PlivoSttProvider {
    pub fn url(&self) -> String {
        let c = &self.config;
        let mut q: Vec<(String, String)> = vec![
            ("model".into(), c.model.clone()),
            ("language".into(), c.language.clone()),
            ("encoding".into(), "linear16".into()),
            ("sample_rate".into(), c.sample_rate.to_string()),
            ("interim_results".into(), "true".into()),
            ("vad_events".into(), "true".into()),
            ("endpointing".into(), c.endpointing_ms.map(|m| m.to_string()).unwrap_or_else(|| "false".into())),
            ("mayna_punct_hold".into(), "0".into()),
        ];
        if c.language == "multi" {
            q.push(("mayna_languages".into(), c.languages.clone()));
        }
        for k in &c.keyterms {
            q.push(("keyterm".into(), k.clone()));
        }
        let qs = q.iter().map(|(k, v)| format!("{}={}", k, percent_encode(v))).collect::<Vec<_>>().join("&");
        format!("{}/v1/Account/{}/STT/Realtime/?{}", c.api_base.trim_end_matches('/'), c.auth_id, qs)
    }
}

#[derive(Debug, Deserialize)]
struct Alternative {
    #[serde(default)]
    transcript: String,
    #[serde(default)]
    languages: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct Channel {
    #[serde(default)]
    alternatives: Vec<Alternative>,
}

#[derive(Debug, Deserialize)]
struct Message {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    is_final: bool,
    #[serde(default)]
    from_finalize: bool,
    #[serde(default)]
    channel: Option<serde_json::Value>,
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    message: Option<String>,
}

impl SttProvider for PlivoSttProvider {
    fn name(&self) -> &'static str {
        "plivo"
    }

    fn audio(&self) -> &AudioSpec {
        &self.audio
    }

    fn handshake(&self) -> Handshake {
        let basic = base64::engine::general_purpose::STANDARD
            .encode(format!("{}:{}", self.config.auth_id, self.config.auth_token));
        Handshake::new(self.url()).header("Authorization", format!("Basic {basic}"))
    }

    fn encode_audio(&self, pcm_le: &[u8]) -> Outgoing {
        Outgoing::Binary(pcm_le.to_vec())
    }

    fn finalize_msg(&self) -> Option<Outgoing> {
        Some(Outgoing::Text(r#"{"type":"Finalize"}"#.into()))
    }

    fn close_msg(&self) -> Option<Outgoing> {
        Some(Outgoing::Text(r#"{"type":"CloseStream"}"#.into()))
    }

    fn keepalive(&self) -> Option<(Duration, Outgoing)> {
        // The stream closes after ~10 s without audio or a message.
        Some((Duration::from_secs(4), Outgoing::Text(r#"{"type":"KeepAlive"}"#.into())))
    }

    fn parse(&self, msg: WsMessage<'_>) -> SttEvent {
        let WsMessage::Text(text) = msg else { return SttEvent::Ignore };
        let m: Message = match serde_json::from_str(text) {
            Ok(m) => m,
            Err(e) => return SttEvent::Error(format!("unparseable message ({e})")),
        };
        match m.kind.as_str() {
            "Results" => {
                let alt = m
                    .channel
                    .and_then(|c| serde_json::from_value::<Channel>(c).ok())
                    .and_then(|c| c.alternatives.into_iter().next());
                let (transcript, language) = match alt {
                    Some(a) => {
                        let lang = a.languages.first().cloned();
                        (a.transcript, lang)
                    }
                    None => (String::new(), None),
                };
                if m.is_final && m.from_finalize {
                    SttEvent::Final { text: transcript, language, audio_ms: None }
                } else if m.is_final {
                    if transcript.trim().is_empty() {
                        SttEvent::Ignore
                    } else {
                        SttEvent::Segment { text: transcript, language }
                    }
                } else if transcript.trim().is_empty() {
                    SttEvent::Ignore
                } else {
                    SttEvent::Partial { text: transcript, language }
                }
            }
            "SpeechStarted" => SttEvent::SpeechStarted,
            "SpeechStopped" => SttEvent::SpeechEnded,
            "error" => SttEvent::Error(format!(
                "{}: {}",
                m.code.unwrap_or_default(),
                m.message.unwrap_or_default()
            )),
            _ => SttEvent::Ignore, // UtteranceEnd, Metadata
        }
    }
}

/// Plivo STT as a pipeline processor.
pub struct PlivoSttHandler {
    service: SttService<PlivoSttProvider>,
}

impl PlivoSttHandler {
    pub fn new(config: PlivoSttConfig) -> Self {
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

    fn p() -> PlivoSttProvider {
        PlivoSttConfig { auth_id: "MAID".into(), auth_token: "tok".into(), keyterms: vec!["Adi".into(), "New Delhi".into()], ..Default::default() }
            .split()
            .1
    }

    #[test]
    fn url_and_auth() {
        let p = p();
        let h = p.handshake();
        assert!(h.url.starts_with("wss://api.plivo.com/v1/Account/MAID/STT/Realtime/?model=mayna-v1&language=multi&encoding=linear16&sample_rate=8000"));
        assert!(h.url.contains("endpointing=192"));
        assert!(h.url.contains("mayna_languages=hi%2Cen"));
        assert!(h.url.contains("keyterm=Adi&keyterm=New%20Delhi"));
        assert_eq!(h.headers[0], ("Authorization".into(), "Basic TUFJRDp0b2s=".into()));
        let off = PlivoSttConfig { endpointing_ms: None, language: "hi".into(), ..Default::default() }.split().1;
        assert!(off.url().contains("endpointing=false"));
        assert!(!off.url().contains("mayna_languages"));
    }

    #[test]
    fn control_messages() {
        let p = p();
        assert_eq!(p.finalize_msg(), Some(Outgoing::Text(r#"{"type":"Finalize"}"#.into())));
        assert_eq!(p.close_msg(), Some(Outgoing::Text(r#"{"type":"CloseStream"}"#.into())));
        assert!(p.keepalive().unwrap().0 < Duration::from_secs(10));
    }

    fn results(is_final: bool, from_finalize: bool, t: &str) -> String {
        serde_json::json!({"type":"Results","channel_index":[0,1],"start":1.2,"duration":2.0,"is_final":is_final,
            "speech_final":is_final,"from_finalize":from_finalize,
            "channel":{"alternatives":[{"transcript":t,"confidence":0.9,"languages":["hi","en"]}]}}).to_string()
    }

    #[test]
    fn results_mapping() {
        let p = p();
        assert_eq!(
            p.parse(WsMessage::Text(&results(false, false, "नमस्ते how"))),
            SttEvent::Partial { text: "नमस्ते how".into(), language: Some("hi".into()) }
        );
        assert_eq!(
            p.parse(WsMessage::Text(&results(true, false, "नमस्ते, how are you?"))),
            SttEvent::Segment { text: "नमस्ते, how are you?".into(), language: Some("hi".into()) }
        );
        assert_eq!(
            p.parse(WsMessage::Text(&results(true, true, "theek hai"))),
            SttEvent::Final { text: "theek hai".into(), language: Some("hi".into()), audio_ms: None }
        );
        // The answer to a Finalize with nothing open is empty but still closes the turn.
        assert_eq!(
            p.parse(WsMessage::Text(&results(true, true, ""))),
            SttEvent::Final { text: String::new(), language: Some("hi".into()), audio_ms: None }
        );
        assert_eq!(p.parse(WsMessage::Text(&results(true, false, ""))), SttEvent::Ignore);
    }

    #[test]
    fn other_messages() {
        let p = p();
        assert_eq!(p.parse(WsMessage::Text(r#"{"type":"SpeechStarted","channel":[0,1],"timestamp":1.25}"#)), SttEvent::SpeechStarted);
        assert_eq!(p.parse(WsMessage::Text(r#"{"type":"SpeechStopped","channel":[0,1],"timestamp":3.3}"#)), SttEvent::SpeechEnded);
        assert_eq!(p.parse(WsMessage::Text(r#"{"type":"UtteranceEnd","channel":[0,1],"last_word_end":3.28}"#)), SttEvent::Ignore);
        assert_eq!(p.parse(WsMessage::Text(r#"{"type":"Metadata","request_id":"x","duration":9.1}"#)), SttEvent::Ignore);
        assert_eq!(
            p.parse(WsMessage::Text(r#"{"type":"error","code":"invalid_request","number":8100,"status_code":400,"message":"bad"}"#)),
            SttEvent::Error("invalid_request: bad".into())
        );
    }
}
