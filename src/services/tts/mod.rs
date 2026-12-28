//! Text-to-speech services.
//!
//! Deepgram and Sarvam stream over WebSocket and are gated by the features that
//! pull in `tokio-tungstenite`; Piper runs locally and is gated by the feature
//! that pulls in `ort`.

#[cfg(feature = "tts-deepgram")]
pub mod deepgram;
#[cfg(feature = "tts-piper")]
pub mod piper;
#[cfg(feature = "tts-sarvam")]
pub mod sarvam;
#[cfg(feature = "tts-sarvam")]
pub mod sarvam_rest;
#[cfg(feature = "tts-sarvam")]
pub mod sarvam_stream;
/// One-shot synthesis (`TtsSynthesizer`), the shape dubbing needs; always compiled.
pub mod synth;
/// A pipeline TTS processor for any `TtsSynthesizer`; always compiled.
pub mod synth_handler;
#[cfg(feature = "tts-vartaloop")]
pub mod vartaloop;
#[cfg(feature = "tts-pocket")]
pub mod pocket;

#[cfg(feature = "tts-deepgram")]
pub use deepgram::{DeepgramEncoding, DeepgramTtsConfig, DeepgramTtsHandler};
#[cfg(feature = "tts-piper")]
pub use piper::{PiperModel, PiperQuality, PiperTtsConfig, PiperTtsHandler};
#[cfg(feature = "tts-sarvam")]
pub use sarvam::{SarvamTtsConfig, SarvamTtsHandler, TtsModelConfig, get_model_config};
#[cfg(feature = "tts-sarvam")]
pub use sarvam_rest::{SarvamRestTts, SarvamRestTtsConfig};
#[cfg(feature = "tts-sarvam")]
pub use sarvam_stream::{SarvamStreamTts, SarvamStreamTtsConfig};
pub use synth::{Pcm, PcmChunks, TtsSynthesizer};
pub use synth_handler::{SynthTtsConfig, SynthTtsHandler};
#[cfg(feature = "tts-vartaloop")]
pub use vartaloop::{VartaloopSession, VartaloopSessionStats, VartaloopTts, VartaloopTtsConfig};
#[cfg(feature = "tts-pocket")]
pub use pocket::{PocketTts, PocketTtsConfig};
