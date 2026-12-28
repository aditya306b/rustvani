//! Kyutai Pocket TTS through a local HTTP bridge, as a [`TtsSynthesizer`].
//!
//! Pocket TTS is a pure-PyTorch package with no Rust bindings or ONNX export,
//! so it runs as `bridge/pocket_bridge.py` on `127.0.0.1` and this client
//! streams from it: `POST /tts {"text","voice"}` returns raw PCM16 LE at the
//! model's rate (24 kHz) in a chunked body, as the model generates it. Dropping
//! the returned [`PcmChunks`] receiver aborts the request; the bridge notices
//! the closed connection and stops generating (barge-in).
//!
//! Pocket's voices speak English (plus a few European languages), not Hindi:
//! Devanagari comes out as noise, so prompts must ask for Roman-script Hinglish.

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use serde_json::json;
use tokio::sync::mpsc;

use crate::error::{PipecatError, Result};

use super::synth::{Pcm, PcmChunks, TtsSynthesizer};

#[derive(Debug, Clone)]
pub struct PocketTtsConfig {
    pub base_url: String,
    pub voice: String,
    /// The bridge model's rate (Pocket TTS: 24 kHz).
    pub sample_rate: u32,
}

impl Default for PocketTtsConfig {
    fn default() -> Self {
        Self { base_url: "http://127.0.0.1:7395".into(), voice: "alba".into(), sample_rate: 24_000 }
    }
}

pub struct PocketTts {
    config: PocketTtsConfig,
    client: reqwest::Client,
}

impl PocketTts {
    pub fn new(config: PocketTtsConfig) -> Self {
        Self { config, client: reqwest::Client::new() }
    }

    /// `GET /health` — the bridge's sample rate, to check it matches.
    pub async fn health(&self) -> Result<serde_json::Value> {
        let r = self
            .client
            .get(format!("{}/health", self.config.base_url))
            .timeout(std::time::Duration::from_secs(5))
            .send()
            .await
            .map_err(|e| PipecatError::pipeline(format!("Pocket bridge unreachable: {e}")))?;
        r.json().await.map_err(|e| PipecatError::pipeline(format!("Pocket bridge health: {e}")))
    }
}

#[async_trait]
impl TtsSynthesizer for PocketTts {
    fn name(&self) -> &'static str {
        "pocket"
    }

    fn model(&self) -> String {
        format!("pocket/{}", self.config.voice)
    }

    fn supports(&self, lang: &str) -> bool {
        // Roman-script Hinglish is read as English.
        let l = lang.to_ascii_lowercase();
        l.starts_with("en") || l.starts_with("hi")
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
        let voice = if voice.is_empty() { self.config.voice.clone() } else { voice.to_string() };
        let resp = self
            .client
            .post(format!("{}/tts", self.config.base_url))
            .json(&json!({ "text": text, "voice": voice }))
            .send()
            .await
            .map_err(|e| PipecatError::pipeline(format!("Pocket bridge: {e}")))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(PipecatError::pipeline(format!("Pocket bridge HTTP {status}: {body}")));
        }
        let (tx, rx) = mpsc::channel::<Result<Bytes>>(64);
        tokio::spawn(async move {
            let mut body = resp.bytes_stream();
            let mut carry: Option<u8> = None; // keep samples whole across chunk edges
            loop {
                let next = tokio::select! {
                    n = body.next() => n,
                    _ = tx.closed() => return, // dropping the body closes the connection: the bridge stops
                };
                match next {
                    Some(Ok(b)) => {
                        let mut v = Vec::with_capacity(b.len() + 1);
                        if let Some(c) = carry.take() {
                            v.push(c);
                        }
                        v.extend_from_slice(&b);
                        if v.len() % 2 == 1 {
                            carry = v.pop();
                        }
                        if !v.is_empty() && tx.send(Ok(Bytes::from(v))).await.is_err() {
                            return;
                        }
                    }
                    Some(Err(e)) => {
                        let _ = tx.send(Err(PipecatError::pipeline(format!("Pocket bridge stream: {e}")))).await;
                        return;
                    }
                    None => return,
                }
            }
        });
        Ok(PcmChunks { rate: self.config.sample_rate, channels: 1, chunks: rx })
    }
}
