use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket};
use tokio::time::Instant;
use tokio::sync::mpsc;

use crate::frames::{AudioRawData, Frame, FrameDirection, FrameInner, FrameProcessor, SystemFrame};
use crate::serializers::{FrameSerializer, SerializedInput, SerializedOutput};
use crate::transport::{BaseTransport, TransportParams};
use crate::transport::incoming::dispatch_text_message;
use crate::transport::output::OutputMessage;

// ---------------------------------------------------------------------------
// WebSocketParams
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct WebSocketParams {
    pub transport: TransportParams,
}

impl Default for WebSocketParams {
    fn default() -> Self {
        Self {
            transport: TransportParams {
                audio_in_enabled:         true,
                audio_in_sample_rate:     Some(16_000),
                audio_in_channels:        1,
                audio_in_passthrough:     true,
                audio_in_stream_on_start: true,
                ..TransportParams::default()
            },
        }
    }
}

// ---------------------------------------------------------------------------
// Real-time pacing of outgoing audio
// ---------------------------------------------------------------------------

/// Pace outgoing audio in real time instead of sending it as fast as the TTS
/// makes it. The far end (a phone platform) plays what it receives in real time;
/// with pacing it holds only `lead` of audio, so an interruption has little to
/// flush and the server knows what is actually playing.
#[derive(Debug, Clone, Copy)]
pub struct PacingConfig {
    /// How far ahead of the playout clock audio may be sent.
    pub lead: Duration,
    /// When playback is idle, wait for this much audio (or this long) before
    /// starting, so a late second chunk does not leave a hole.
    pub prebuffer: Duration,
    /// A pause in playback shorter than this, inside speech, counts as an underrun.
    pub underrun_min: Duration,
    /// Pauses longer than this are taken as turn boundaries, not underruns.
    pub underrun_max: Duration,
}

impl Default for PacingConfig {
    fn default() -> Self {
        Self {
            lead: Duration::from_millis(200),
            prebuffer: Duration::from_millis(80),
            underrun_min: Duration::from_millis(40),
            underrun_max: Duration::from_millis(1500),
        }
    }
}

/// What the paced sender saw; read it for the call record.
#[derive(Debug, Clone, Default)]
pub struct PlayoutStats {
    /// When what has been sent so far finishes playing at the far end.
    pub playout_end: Option<Instant>,
    pub audio_sent_ms: u64,
    /// Gaps in playback between `underrun_min` and `underrun_max`, in ms.
    pub underrun_gaps_ms: Vec<u64>,
    /// Utterances started from idle.
    pub starts: u32,
    pub interruptions: u32,
    /// Audio dropped by interruptions: queued here plus sent but unplayed.
    pub flushed_ms: Vec<u64>,
    /// Largest amount of audio ever sent ahead of playback.
    pub max_ahead_ms: u64,
}

impl PlayoutStats {
    /// Whether agent audio is audible right now (by the playout clock).
    pub fn playing(&self, now: Instant) -> bool {
        self.playout_end.is_some_and(|e| e > now)
    }
}

// ---------------------------------------------------------------------------
// WebSocketTransport
// ---------------------------------------------------------------------------

pub struct WebSocketTransport {
    base:         Arc<BaseTransport>,
    audio_out_rx: std::sync::Mutex<Option<mpsc::Receiver<OutputMessage>>>,
    /// Optional wire-protocol serializer (e.g. Twilio). When set, all socket
    /// I/O is routed through it instead of the raw-PCM path.
    serializer:   std::sync::Mutex<Option<Box<dyn FrameSerializer>>>,
    audio_in_sample_rate:  u32,
    audio_out_sample_rate: u32,
    pacing: Mutex<Option<PacingConfig>>,
    playout: Arc<Mutex<PlayoutStats>>,
}

const AUDIO_OUT_CHANNEL_CAP: usize = 150;

impl WebSocketTransport {
    pub fn new(name: &str, params: WebSocketParams) -> Self {
        let audio_in_sample_rate = params.transport.audio_in_sample_rate.unwrap_or(16_000);
        let audio_out_sample_rate =
            params.transport.audio_out_sample_rate.unwrap_or(audio_in_sample_rate);

        let base = Arc::new(BaseTransport::new(name, params.transport));

        let (audio_out_tx, audio_out_rx) = mpsc::channel::<OutputMessage>(AUDIO_OUT_CHANNEL_CAP);
        base.set_audio_out_tx(audio_out_tx);

        Self {
            base,
            audio_out_rx: std::sync::Mutex::new(Some(audio_out_rx)),
            serializer: std::sync::Mutex::new(None),
            audio_in_sample_rate,
            audio_out_sample_rate,
            pacing: Mutex::new(None),
            playout: Arc::new(Mutex::new(PlayoutStats::default())),
        }
    }

    /// Turn on real-time pacing of outgoing audio (call before `run_socket`).
    /// Returns the live playout stats.
    pub fn set_pacing(&self, cfg: PacingConfig) -> Arc<Mutex<PlayoutStats>> {
        *self.pacing.lock().unwrap() = Some(cfg);
        self.playout.clone()
    }

    pub fn playout_stats(&self) -> Arc<Mutex<PlayoutStats>> {
        self.playout.clone()
    }

    pub fn input(&self) -> FrameProcessor {
        self.base.input()
    }

    pub fn output(&self) -> FrameProcessor {
        self.base.output()
    }

    /// Install a wire-protocol serializer. Call before [`run_socket`](Self::run_socket).
    ///
    /// With a serializer set, incoming provider messages are decoded via
    /// [`FrameSerializer::deserialize`] and outgoing audio/interruptions are
    /// encoded via [`FrameSerializer::serialize`]; without one, the transport
    /// uses its raw 16 kHz-PCM path.
    pub fn set_serializer(&self, serializer: Box<dyn FrameSerializer>) {
        *self.serializer.lock().unwrap() = Some(serializer);
    }

    /// Drive the WebSocket connection until it closes.
    ///
    /// Arm 1 — `socket.recv()`: incoming messages from the client.
    ///
    ///   - With a serializer: every Text/Binary message is passed to
    ///     `deserialize`; audio frames go to the input transport, other frames
    ///     (e.g. DTMF) are pushed downstream.
    ///   - Without a serializer: Binary → raw 16 kHz PCM; Text → RAVI/control
    ///     dispatch.
    ///
    /// Arm 2 — `audio_out_rx.recv()`: outgoing pipeline messages.
    ///
    ///   - With a serializer: `Audio`/`Interruption` are re-framed and
    ///     `serialize`d (Twilio `media`/`clear` events).
    ///   - Without a serializer: `Audio` → binary frame, `Interruption` → JSON
    ///     clear marker.
    ///
    /// On close, a serializer's `serialize(EndFrame)` is invoked to drive
    /// provider-side teardown (e.g. Twilio auto hang-up).
    pub async fn run_socket(
        &self,
        mut socket: WebSocket,
        push_tx: mpsc::Sender<(Frame, FrameDirection)>,
    ) {
        let mut audio_out_rx = self
            .audio_out_rx
            .lock()
            .unwrap()
            .take()
            .expect("run_socket called more than once on the same WebSocketTransport");

        let mut serializer = self.serializer.lock().unwrap().take();

        let base = self.base.clone();

        if let Some(ser) = serializer.as_mut() {
            ser.setup(self.audio_in_sample_rate, self.audio_out_sample_rate).await;
        }

        let pacing = *self.pacing.lock().unwrap();
        let playout = self.playout.clone();
        let bytes_per_ms = (self.audio_out_sample_rate as f64 * 2.0 / 1000.0).max(1.0);
        let dur_of = |n: usize| Duration::from_secs_f64(n as f64 / bytes_per_ms / 1000.0);
        // Paced mode: audio waits here and leaves on the playout clock.
        let mut paced: VecDeque<Vec<u8>> = VecDeque::new();
        let mut paced_bytes: usize = 0;
        let mut first_queued_at: Option<Instant> = None;
        let mut playout_end: Option<Instant> = None;

        loop {
            // When the next paced chunk may go out (None = nothing to send).
            let next_send: Option<Instant> = match (pacing, paced.is_empty()) {
                (Some(p), false) => {
                    let now = Instant::now();
                    match playout_end.filter(|e| *e > now) {
                        Some(end) => Some(end.checked_sub(p.lead).unwrap_or(now)),
                        None => {
                            // Idle: start once the prebuffer is full or has waited long enough.
                            if dur_of(paced_bytes) >= p.prebuffer {
                                Some(now)
                            } else {
                                Some(first_queued_at.unwrap_or(now) + p.prebuffer)
                            }
                        }
                    }
                }
                _ => None,
            };
            let send_timer = tokio::time::sleep_until(next_send.unwrap_or_else(|| Instant::now() + Duration::from_secs(3600)));
            tokio::pin!(send_timer);
            tokio::select! {
                biased;
                // ----------------------------------------------------------------
                // Arm 1: incoming messages → pipeline
                // ----------------------------------------------------------------
                msg = socket.recv() => {
                    match msg {
                        Some(Ok(Message::Binary(bytes))) => {
                            if let Some(ser) = serializer.as_mut() {
                                let input = SerializedInput::Binary(bytes.to_vec());
                                if let Some(frame) = ser.deserialize(&input).await {
                                    Self::dispatch_incoming_frame(&base, &push_tx, frame).await;
                                }
                            } else {
                                let data = AudioRawData::new(bytes.to_vec(), 16_000, 1);
                                base.push_audio_frame(data).await;
                            }
                        }

                        Some(Ok(Message::Text(text))) => {
                            if let Some(ser) = serializer.as_mut() {
                                let input = SerializedInput::Text(text.to_string());
                                if let Some(frame) = ser.deserialize(&input).await {
                                    Self::dispatch_incoming_frame(&base, &push_tx, frame).await;
                                }
                            } else {
                                dispatch_text_message(&text, &push_tx).await;
                            }
                        }

                        Some(Ok(Message::Close(_))) | None => {
                            log::debug!("WebSocketTransport: client closed connection");
                            break;
                        }

                        Some(Ok(_)) => {} // ping / pong — ignore

                        Some(Err(e)) => {
                            log::warn!("WebSocketTransport: socket error: {}", e);
                            break;
                        }
                    }
                }

                // ----------------------------------------------------------------
                // Arm 2: outgoing pipeline messages → client
                // ----------------------------------------------------------------
                output_msg = audio_out_rx.recv() => {
                    match output_msg {
                        Some(OutputMessage::Audio(bytes)) if pacing.is_some() => {
                            if paced.is_empty() && playout_end.map_or(true, |e| e <= Instant::now()) {
                                first_queued_at = Some(Instant::now());
                            }
                            paced_bytes += bytes.len();
                            paced.push_back(bytes);
                        }

                        Some(OutputMessage::Audio(bytes)) => {
                            if let Some(ser) = serializer.as_mut() {
                                let frame =
                                    Frame::output_audio(bytes, self.audio_out_sample_rate, 1);
                                if let Some(out) = ser.serialize(&frame).await {
                                    if Self::send_serialized(&mut socket, out).await.is_err() {
                                        log::warn!("WebSocketTransport: failed to send audio");
                                        break;
                                    }
                                }
                            } else if socket.send(Message::Binary(bytes.into())).await.is_err() {
                                log::warn!("WebSocketTransport: failed to send audio");
                                break;
                            }
                        }

                        Some(OutputMessage::Text(json)) => {
                            // RAVI protocol messages (bot-ready, transcriptions, etc.)
                            if socket.send(Message::Text(json.into())).await.is_err() {
                                log::warn!("WebSocketTransport: failed to send RAVI text message");
                                break;
                            }
                        }

                        Some(OutputMessage::Interruption) => {
                            if pacing.is_some() {
                                let now = Instant::now();
                                let unplayed = playout_end.filter(|e| *e > now).map(|e| e - now).unwrap_or_default();
                                let flushed = unplayed + dur_of(paced_bytes);
                                let mut st = playout.lock().unwrap();
                                st.interruptions += 1;
                                if !flushed.is_zero() && st.flushed_ms.len() < 200 {
                                    st.flushed_ms.push(flushed.as_millis() as u64);
                                }
                                st.playout_end = None;
                                drop(st);
                                paced.clear();
                                paced_bytes = 0;
                                playout_end = None;
                                first_queued_at = None;
                            }
                            // Drain stale audio chunks queued before the marker.
                            while let Ok(queued) = audio_out_rx.try_recv() {
                                match queued {
                                    OutputMessage::Audio(_) => {}    // discard
                                    OutputMessage::Interruption => break,
                                    OutputMessage::Text(_) => {}     // discard (shouldn't queue during interruption)
                                }
                            }

                            let send_result = if let Some(ser) = serializer.as_mut() {
                                match ser.serialize(&Frame::interruption()).await {
                                    Some(out) => Self::send_serialized(&mut socket, out).await,
                                    None => Ok(()),
                                }
                            } else {
                                socket
                                    .send(Message::Text(r#"{"type":"interruption"}"#.into()))
                                    .await
                            };

                            if send_result.is_err() {
                                log::warn!("WebSocketTransport: failed to send interruption");
                                break;
                            }
                            log::debug!("WebSocketTransport: sent interruption to client");
                        }

                        None => break, // pipeline shut down
                    }
                }

                // ----------------------------------------------------------------
                // Arm 3 (paced mode): the next chunk's turn on the playout clock
                // ----------------------------------------------------------------
                _ = &mut send_timer, if next_send.is_some() => {
                    let Some(bytes) = paced.pop_front() else { continue };
                    paced_bytes -= bytes.len();
                    let p = pacing.expect("paced mode");
                    let now = Instant::now();
                    let d = dur_of(bytes.len());
                    let start = match playout_end {
                        Some(e) if e > now => e,
                        Some(e) => {
                            let gap = now - e;
                            let mut st = playout.lock().unwrap();
                            if gap >= p.underrun_min && gap <= p.underrun_max {
                                if st.underrun_gaps_ms.len() < 500 {
                                    st.underrun_gaps_ms.push(gap.as_millis() as u64);
                                }
                            } else if gap > p.underrun_max {
                                st.starts += 1;
                            }
                            now
                        }
                        None => {
                            playout.lock().unwrap().starts += 1;
                            now
                        }
                    };
                    playout_end = Some(start + d);
                    {
                        let mut st = playout.lock().unwrap();
                        st.playout_end = playout_end;
                        st.audio_sent_ms += d.as_millis() as u64;
                        let ahead = (start + d - now).as_millis() as u64;
                        st.max_ahead_ms = st.max_ahead_ms.max(ahead);
                    }
                    if paced.is_empty() {
                        first_queued_at = None;
                    }
                    if let Some(ser) = serializer.as_mut() {
                        let frame = Frame::output_audio(bytes, self.audio_out_sample_rate, 1);
                        if let Some(out) = ser.serialize(&frame).await {
                            if Self::send_serialized(&mut socket, out).await.is_err() {
                                log::warn!("WebSocketTransport: failed to send audio");
                                break;
                            }
                        }
                    } else if socket.send(Message::Binary(bytes.into())).await.is_err() {
                        log::warn!("WebSocketTransport: failed to send audio");
                        break;
                    }
                }
            }
        }

        // Give the serializer a chance to tear down the provider session
        // (e.g. Twilio auto hang-up on EndFrame). Any serialized output here is
        // best-effort — the socket may already be closing.
        if let Some(ser) = serializer.as_mut() {
            if let Some(out) = ser.serialize(&Frame::end()).await {
                let _ = Self::send_serialized(&mut socket, out).await;
            }
        }

        let _ = push_tx
            .send((Frame::end(), FrameDirection::Downstream))
            .await;
    }

    /// Route a deserialized incoming frame: audio to the input transport,
    /// everything else (DTMF, control) downstream into the pipeline.
    async fn dispatch_incoming_frame(
        base: &BaseTransport,
        push_tx: &mpsc::Sender<(Frame, FrameDirection)>,
        frame: Frame,
    ) {
        match frame.inner {
            FrameInner::System(SystemFrame::InputAudioRaw(data)) => {
                base.push_audio_frame(data).await;
            }
            _ => {
                let _ = push_tx.send((frame, FrameDirection::Downstream)).await;
            }
        }
    }

    /// Send a serializer's output over the socket as the matching frame type.
    async fn send_serialized(
        socket: &mut WebSocket,
        out: SerializedOutput,
    ) -> Result<(), axum::Error> {
        match out {
            SerializedOutput::Text(t) => socket.send(Message::Text(t.into())).await,
            SerializedOutput::Binary(b) => socket.send(Message::Binary(b.into())).await,
        }
    }
}
