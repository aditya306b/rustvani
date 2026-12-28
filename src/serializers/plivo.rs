//! Plivo bidirectional audio-stream WebSocket serializer.
//!
//! Plivo's `<Stream bidirectional="true" contentType="audio/x-mulaw;rate=8000">`
//! opens a WebSocket to your server and speaks JSON:
//!
//! | Plivo event      | Dir | Handling |
//! |------------------|-----|----------|
//! | `start`          | in  | Parsed by [`PlivoStart::parse`] to build the serializer (`streamId`, `callId`, `accountId`) |
//! | `media`          | in  | base64 µ-law @ 8 kHz → pipeline rate → `InputAudioRaw` |
//! | `dtmf`           | in  | → `InputDTMFFrame` |
//! | `playedStream`, `clearedAudio`, `stop` | in | not turned into frames |
//! | `playAudio`      | out | `OutputAudioRaw` → 8 kHz µ-law, base64, `{"contentType":"audio/x-mulaw","sampleRate":8000}` |
//! | `clearAudio`     | out | on interruption: Plivo drops the audio it has queued (barge-in) |
//! | `checkpoint`     | out | [`PlivoFrameSerializer::checkpoint`]; Plivo answers `playedStream` when playback reaches it |
//!
//! Hang-up: with `keepCallAlive="true"` on the `<Stream>`, closing the socket
//! does **not** end the call, so on `EndFrame`/`CancelFrame` the serializer
//! (feature `serializer-plivo`) DELETEs the call over Plivo's REST API
//! (`/v1/Account/{auth_id}/Call/{call_uuid}/`). Without credentials it does not,
//! and the call ends when the stream times out or the caller hangs up.
//!
//! Webhook and WebSocket-upgrade authenticity is checked separately with
//! [`super::plivo_signature::validate_v3_signature`], before the socket is
//! accepted: the serializer only ever sees an already-trusted stream.

use async_trait::async_trait;
use base64::Engine;
use serde_json::json;

use crate::audio_process::resamplers::{ResamplerQuality, StreamResampler};
use crate::frames::{ControlFrame, DataFrame, Frame, FrameInner, KeypadEntry, SystemFrame};

use super::g711::{pcm_to_ulaw, ulaw_to_pcm};
use super::{FrameSerializer, SerializedInput, SerializedOutput};

const RESAMPLER_QUALITY: ResamplerQuality = ResamplerQuality::Medium;
const PLIVO_RATE: u32 = 8000;

/// Plivo account credentials, used only for REST hang-up.
#[derive(Debug, Clone)]
pub struct PlivoCredentials {
    pub auth_id: String,
    pub auth_token: String,
    /// `https://api.plivo.com` unless overridden (tests point it at a fake).
    pub api_base: String,
}

impl PlivoCredentials {
    pub fn new(auth_id: impl Into<String>, auth_token: impl Into<String>) -> Self {
        Self { auth_id: auth_id.into(), auth_token: auth_token.into(), api_base: "https://api.plivo.com".into() }
    }
}

/// Hang a call up over Plivo's REST API (`DELETE /v1/Account/{id}/Call/{uuid}/`).
/// With `keepCallAlive="true"` on the `<Stream>`, closing the socket does not
/// end the call, so a server that ends the conversation itself calls this.
#[cfg(feature = "serializer-plivo")]
pub async fn plivo_hang_up(creds: &PlivoCredentials, call_uuid: &str) {
    PlivoFrameSerializer::hang_up_call(creds.clone(), call_uuid.to_string()).await
}

/// Configuration for [`PlivoFrameSerializer`].
#[derive(Debug, Clone)]
pub struct PlivoInputParams {
    /// Override for the pipeline input rate; `None` uses the rate given to `setup`.
    pub sample_rate: Option<u32>,
    /// Hang the call up over REST on End/Cancel (needs credentials and a call id).
    pub auto_hang_up: bool,
}

impl Default for PlivoInputParams {
    fn default() -> Self {
        Self { sample_rate: None, auto_hang_up: true }
    }
}

/// The identifiers in Plivo's `start` event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlivoStart {
    pub stream_id: String,
    pub call_id: Option<String>,
    pub account_id: Option<String>,
}

impl PlivoStart {
    /// Parse a Plivo stream message; `Some` only for a `start` event.
    pub fn parse(text: &str) -> Option<Self> {
        let msg: serde_json::Value = serde_json::from_str(text).ok()?;
        if msg.get("event")?.as_str()? != "start" {
            return None;
        }
        let start = msg.get("start")?;
        let stream_id = start
            .get("streamId")
            .or_else(|| msg.get("streamId"))
            .and_then(|v| v.as_str())?
            .to_string();
        Some(Self {
            stream_id,
            call_id: start.get("callId").and_then(|v| v.as_str()).map(String::from),
            account_id: start.get("accountId").and_then(|v| v.as_str()).map(String::from),
        })
    }
}

/// Serializer for Plivo's bidirectional audio streaming protocol.
pub struct PlivoFrameSerializer {
    stream_id: String,
    call_id: Option<String>,
    credentials: Option<PlivoCredentials>,
    params: PlivoInputParams,
    sample_rate: u32,
    input_resampler: Option<StreamResampler>,
    output_resampler: Option<(u32, StreamResampler)>,
    hangup_attempted: bool,
}

impl PlivoFrameSerializer {
    pub fn new(
        stream_id: impl Into<String>,
        call_id: Option<String>,
        credentials: Option<PlivoCredentials>,
        params: PlivoInputParams,
    ) -> Self {
        Self {
            stream_id: stream_id.into(),
            call_id,
            credentials,
            params,
            sample_rate: 0,
            input_resampler: None,
            output_resampler: None,
            hangup_attempted: false,
        }
    }

    pub fn from_start(start: PlivoStart, credentials: Option<PlivoCredentials>, params: PlivoInputParams) -> Self {
        Self::new(start.stream_id, start.call_id, credentials, params)
    }

    pub fn stream_id(&self) -> &str {
        &self.stream_id
    }

    /// A `checkpoint` event: Plivo replies `playedStream` with this name once
    /// everything queued before it has played.
    pub fn checkpoint(&self, name: &str) -> SerializedOutput {
        SerializedOutput::Text(json!({ "event": "checkpoint", "streamId": self.stream_id, "name": name }).to_string())
    }

    #[cfg(feature = "serializer-plivo")]
    async fn hang_up_call(creds: PlivoCredentials, call_uuid: String) {
        let url = format!(
            "{}/v1/Account/{}/Call/{}/",
            creds.api_base.trim_end_matches('/'),
            creds.auth_id,
            call_uuid
        );
        let client = match reqwest::Client::builder().timeout(std::time::Duration::from_secs(10)).build() {
            Ok(c) => c,
            Err(e) => {
                log::error!("PlivoFrameSerializer: http client: {e}");
                return;
            }
        };
        match client.delete(&url).basic_auth(&creds.auth_id, Some(&creds.auth_token)).send().await {
            Ok(r) if r.status().is_success() => log::info!("PlivoFrameSerializer: hung up call {call_uuid}"),
            Ok(r) if r.status().as_u16() == 404 => log::debug!("PlivoFrameSerializer: call {call_uuid} already ended"),
            Ok(r) => log::error!("PlivoFrameSerializer: hang-up of {call_uuid} failed: HTTP {}", r.status()),
            Err(e) => log::error!("PlivoFrameSerializer: hang-up of {call_uuid} failed: {e}"),
        }
    }

    #[cfg(not(feature = "serializer-plivo"))]
    async fn hang_up_call(_creds: PlivoCredentials, call_uuid: String) {
        log::debug!("PlivoFrameSerializer: hang-up of {call_uuid} skipped (feature `serializer-plivo` off)");
    }

    fn encode_output_audio(&mut self, pcm: &[u8], from_rate: u32) -> Vec<u8> {
        if from_rate == PLIVO_RATE {
            return pcm_to_ulaw(pcm, None);
        }
        if self.output_resampler.as_ref().map(|(r, _)| *r) != Some(from_rate) {
            self.output_resampler = Some((from_rate, StreamResampler::new(from_rate, PLIVO_RATE, RESAMPLER_QUALITY)));
        }
        pcm_to_ulaw(pcm, self.output_resampler.as_mut().map(|(_, r)| r))
    }
}

#[async_trait]
impl FrameSerializer for PlivoFrameSerializer {
    async fn setup(&mut self, audio_in_sample_rate: u32, _audio_out_sample_rate: u32) {
        self.sample_rate = self.params.sample_rate.unwrap_or(audio_in_sample_rate);
        self.input_resampler = if self.sample_rate == PLIVO_RATE {
            None
        } else {
            Some(StreamResampler::new(PLIVO_RATE, self.sample_rate, RESAMPLER_QUALITY))
        };
    }

    async fn serialize(&mut self, frame: &Frame) -> Option<SerializedOutput> {
        let end_or_cancel = matches!(
            &frame.inner,
            FrameInner::Control(ControlFrame::End { .. }) | FrameInner::System(SystemFrame::Cancel { .. })
        );
        if end_or_cancel {
            if self.params.auto_hang_up && !self.hangup_attempted {
                self.hangup_attempted = true;
                if let (Some(creds), Some(call)) = (self.credentials.clone(), self.call_id.clone()) {
                    Self::hang_up_call(creds, call).await;
                }
            }
            return None;
        }

        match &frame.inner {
            FrameInner::System(SystemFrame::Interruption) => Some(SerializedOutput::Text(
                json!({ "event": "clearAudio", "streamId": self.stream_id }).to_string(),
            )),
            FrameInner::Data(DataFrame::OutputAudioRaw(audio)) => {
                let ulaw = self.encode_output_audio(&audio.audio, audio.sample_rate);
                if ulaw.is_empty() {
                    return None;
                }
                Some(SerializedOutput::Text(
                    json!({
                        "event": "playAudio",
                        "media": {
                            "contentType": "audio/x-mulaw",
                            "sampleRate": PLIVO_RATE,
                            "payload": base64::engine::general_purpose::STANDARD.encode(&ulaw),
                        },
                    })
                    .to_string(),
                ))
            }
            _ => None,
        }
    }

    async fn deserialize(&mut self, data: &SerializedInput) -> Option<Frame> {
        let SerializedInput::Text(text) = data else { return None };
        let msg: serde_json::Value = serde_json::from_str(text).ok()?;
        match msg.get("event").and_then(|v| v.as_str())? {
            "media" => {
                let media = msg.get("media")?;
                // Only the caller's side; a both-tracks stream would echo our own voice.
                if let Some(track) = media.get("track").and_then(|t| t.as_str()) {
                    if track != "inbound" {
                        return None;
                    }
                }
                let ulaw = base64::engine::general_purpose::STANDARD.decode(media.get("payload")?.as_str()?).ok()?;
                let pcm = ulaw_to_pcm(&ulaw, self.input_resampler.as_mut());
                if pcm.is_empty() {
                    return None;
                }
                Some(Frame::input_audio(pcm, self.sample_rate, 1))
            }
            "dtmf" => {
                let digit = msg.get("dtmf")?.get("digit")?.as_str()?;
                KeypadEntry::from_digit(digit).map(Frame::input_dtmf)
            }
            "playedStream" | "clearedAudio" => {
                log::debug!("PlivoFrameSerializer: {text}");
                None
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ser() -> PlivoFrameSerializer {
        PlivoFrameSerializer::new("st1", Some("call1".into()), None, PlivoInputParams::default())
    }

    #[test]
    fn start_parses_ids() {
        let m = json!({"event":"start","sequenceNumber":0,"start":{"callId":"c1","streamId":"s1","accountId":"A1",
            "tracks":["inbound"],"mediaFormat":{"encoding":"audio/x-mulaw","sampleRate":8000}},"extra_headers":""});
        let s = PlivoStart::parse(&m.to_string()).unwrap();
        assert_eq!(s, PlivoStart { stream_id: "s1".into(), call_id: Some("c1".into()), account_id: Some("A1".into()) });
        assert!(PlivoStart::parse(r#"{"event":"media"}"#).is_none());
        assert!(PlivoStart::parse("not json").is_none());
    }

    #[tokio::test]
    async fn interruption_is_clear_audio() {
        let mut s = ser();
        s.setup(16000, 16000).await;
        let out = s.serialize(&Frame::interruption()).await.unwrap();
        assert_eq!(out, SerializedOutput::Text(r#"{"event":"clearAudio","streamId":"st1"}"#.into()));
    }

    #[tokio::test]
    async fn output_audio_is_play_audio_mulaw_8k() {
        let mut s = ser();
        s.setup(8000, 8000).await;
        let pcm: Vec<u8> = [0i16, 1000].iter().flat_map(|x| x.to_le_bytes()).collect();
        let SerializedOutput::Text(j) = s.serialize(&Frame::output_audio(pcm, 8000, 1)).await.unwrap() else {
            panic!()
        };
        let v: serde_json::Value = serde_json::from_str(&j).unwrap();
        assert_eq!(v["event"], "playAudio");
        assert_eq!(v["media"]["contentType"], "audio/x-mulaw");
        assert_eq!(v["media"]["sampleRate"], 8000);
        let ulaw = base64::engine::general_purpose::STANDARD.decode(v["media"]["payload"].as_str().unwrap()).unwrap();
        assert_eq!(ulaw, vec![0xFF, 0xCE]);
    }

    #[tokio::test]
    async fn output_audio_at_24k_is_downsampled() {
        let mut s = ser();
        s.setup(16000, 24000).await;
        // 100 ms of a 24 kHz tone → about 800 µ-law bytes once the resampler is primed.
        let mut total = 0;
        for _ in 0..5 {
            let pcm: Vec<u8> = (0..2400)
                .map(|i| (((i as f32) * 0.05).sin() * 8000.0) as i16)
                .flat_map(|x: i16| x.to_le_bytes())
                .collect();
            if let Some(SerializedOutput::Text(j)) = s.serialize(&Frame::output_audio(pcm, 24000, 1)).await {
                let v: serde_json::Value = serde_json::from_str(&j).unwrap();
                total += base64::engine::general_purpose::STANDARD.decode(v["media"]["payload"].as_str().unwrap()).unwrap().len();
            }
        }
        assert!((3000..=4100).contains(&total), "got {total} bytes for 500 ms");
    }

    #[tokio::test]
    async fn media_in_becomes_input_audio_and_outbound_track_is_ignored() {
        let mut s = ser();
        s.setup(16000, 16000).await;
        let payload = base64::engine::general_purpose::STANDARD.encode(vec![0xFFu8; 160]);
        let m = json!({"event":"media","sequenceNumber":3,"streamId":"st1","media":{"track":"inbound","timestamp":"1","chunk":3,"payload":payload}});
        // The 8k→16k resampler may hold the first chunk back; feed a few.
        let mut got = None;
        for _ in 0..4 {
            if let Some(f) = s.deserialize(&SerializedInput::Text(m.to_string())).await {
                got = Some(f);
            }
        }
        assert_eq!(got.unwrap().name(), "InputAudioRawFrame");
        let out = json!({"event":"media","media":{"track":"outbound","payload":payload}});
        assert!(s.deserialize(&SerializedInput::Text(out.to_string())).await.is_none());
    }

    #[tokio::test]
    async fn dtmf_and_other_events() {
        let mut s = ser();
        s.setup(8000, 8000).await;
        let d = json!({"event":"dtmf","dtmf":{"digit":"7"}});
        assert_eq!(s.deserialize(&SerializedInput::Text(d.to_string())).await.unwrap().name(), "InputDTMFFrame");
        for e in ["playedStream", "clearedAudio", "stop", "start"] {
            let m = json!({"event": e, "name": "x"});
            assert!(s.deserialize(&SerializedInput::Text(m.to_string())).await.is_none());
        }
        assert!(s.deserialize(&SerializedInput::Binary(vec![1, 2])).await.is_none());
    }

    #[tokio::test]
    async fn end_without_credentials_sends_nothing() {
        let mut s = ser();
        s.setup(8000, 8000).await;
        assert!(s.serialize(&Frame::end()).await.is_none());
        assert!(s.checkpoint("reply-1") == SerializedOutput::Text(r#"{"event":"checkpoint","name":"reply-1","streamId":"st1"}"#.into()));
    }
}
