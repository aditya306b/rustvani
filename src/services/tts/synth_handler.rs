//! `SynthTtsHandler<S>` — a pipeline TTS processor for any [`TtsSynthesizer`].
//!
//! The streaming handlers in this crate (Sarvam, Deepgram, Piper) each carry
//! their own text buffering, sentence splitting, socket plumbing and barge-in
//! logic. A provider that synthesizes one utterance at a time only needs to
//! implement [`TtsSynthesizer`] (ideally with
//! [`synthesize_streaming`](TtsSynthesizer::synthesize_streaming)); this handler
//! supplies the rest:
//!
//! - buffers `LLMText` and cuts it into sentences (the same splitter the other
//!   handlers use), so synthesis starts on the first sentence;
//! - speaks sentences strictly in order on one worker task, pushing
//!   `OutputAudioRaw` downstream as chunks arrive (resampled to the configured
//!   output rate if the provider's differs);
//! - keeps `LLMFullResponseEnd` behind the audio it ends, so downstream sees it
//!   after the last chunk rather than before;
//! - on `Interruption` aborts the worker: the in-flight
//!   [`PcmChunks`](super::synth::PcmChunks) receiver is dropped, which a
//!   provider uses to stop work (a WebSocket provider closes its socket, which
//!   is how Vartaloop cancels), and queued sentences are discarded.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::{mpsc, Mutex};
use tokio::task::JoinHandle;

use crate::audio_process::resamplers::{ResamplerQuality, StreamResampler};
use crate::error::Result;
use crate::frames::{AudioRawData, ControlFrame, DataFrame, Frame, FrameDirection, FrameHandler, FrameInner, FrameProcessor, SystemFrame};
use crate::utils::sentence_splitter::{extract_sentences, find_sentence_end};
use crate::utils::text_preprocessor::preprocess_for_tts;

use super::synth::TtsSynthesizer;

#[derive(Debug, Clone)]
pub struct SynthTtsConfig {
    /// Provider voice; empty for its default.
    pub voice: String,
    /// BCP-47 language tag passed to the provider.
    pub language: String,
    pub pace: f32,
    /// Rate of the `OutputAudioRaw` this handler emits. Must match the
    /// transport's `audio_out_sample_rate` (the WebSocket transport stamps
    /// outgoing chunks with that rate).
    pub sample_rate: u32,
    /// Don't cut a sentence before this many bytes unless it ends.
    pub min_buffer_size: usize,
    pub max_chunk_length: usize,
    /// Sentences to ask the provider for ahead of the one playing (0 = strictly
    /// one after another). Worth it for a provider that queues in order on one
    /// connection (`VartaloopSession`); costly for a local model that would run
    /// two syntheses at once.
    pub prefetch: usize,
    /// Used when the provider's rate differs from `sample_rate`.
    pub resampler_quality: ResamplerQuality,
}

impl Default for SynthTtsConfig {
    fn default() -> Self {
        Self {
            voice: String::new(),
            language: "hi".into(),
            pace: 1.0,
            sample_rate: 24_000,
            min_buffer_size: 20,
            max_chunk_length: 250,
            prefetch: 0,
            resampler_quality: ResamplerQuality::Medium,
        }
    }
}

enum Job {
    Speak(String),
    /// A frame that must reach downstream after the audio queued before it.
    Forward(Frame),
}

struct Worker {
    tx: mpsc::UnboundedSender<Job>,
    task: JoinHandle<()>,
}

pub struct SynthTtsHandler<S: TtsSynthesizer> {
    name: &'static str,
    synth: Arc<S>,
    config: SynthTtsConfig,
    text_buffer: Mutex<String>,
    worker: Mutex<Option<Worker>>,
    /// Bumped on every interruption; a chunk from an older generation is dropped.
    generation: Arc<AtomicU64>,
}

impl<S: TtsSynthesizer> SynthTtsHandler<S> {
    pub fn new(synth: S, config: SynthTtsConfig) -> Self {
        Self::with_shared(Arc::new(synth), config)
    }

    /// Share one synthesizer (a loaded model, an HTTP client) across calls.
    pub fn with_shared(synth: Arc<S>, config: SynthTtsConfig) -> Self {
        let name = synth.name();
        Self {
            name,
            synth,
            config,
            text_buffer: Mutex::new(String::new()),
            worker: Mutex::new(None),
            generation: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn into_processor(self) -> FrameProcessor {
        let name = format!("{}Tts", self.name);
        FrameProcessor::new(&name, Box::new(self), false)
    }

    async fn spawn_worker(&self, processor: &FrameProcessor) {
        let (tx, rx) = mpsc::unbounded_channel();
        let task = tokio::spawn(run_worker(
            rx,
            processor.clone(),
            self.synth.clone(),
            self.config.clone(),
            self.generation.clone(),
            self.generation.load(Ordering::SeqCst),
        ));
        if let Some(old) = self.worker.lock().await.replace(Worker { tx, task }) {
            old.task.abort();
        }
    }

    async fn stop_worker(&self) {
        if let Some(w) = self.worker.lock().await.take() {
            w.task.abort();
        }
    }

    async fn enqueue(&self, processor: &FrameProcessor, job: Job) {
        let mut guard = self.worker.lock().await;
        let alive = guard.as_ref().map(|w| !w.task.is_finished()).unwrap_or(false);
        if !alive {
            drop(guard);
            self.spawn_worker(processor).await;
            guard = self.worker.lock().await;
        }
        if let Some(w) = guard.as_ref() {
            let _ = w.tx.send(job);
        }
    }
}

/// One queued job inside the worker.
enum Item {
    /// Synthesis not asked for yet.
    Text(String),
    /// Asked for; its audio arrives on `chunks`.
    Audio { text: String, started: std::time::Instant, chunks: super::synth::PcmChunks, first: bool },
    Forward(Frame),
}

async fn start_synth<S: TtsSynthesizer>(synth: &S, cfg: &SynthTtsConfig, text: String) -> Option<Item> {
    let started = std::time::Instant::now();
    match synth.synthesize_streaming(&text, &cfg.language, &cfg.voice, cfg.pace, cfg.sample_rate).await {
        Ok(chunks) => Some(Item::Audio { text, started, chunks, first: true }),
        Err(e) => {
            log::error!("{}: synthesis failed: {e}", synth.name());
            None
        }
    }
}

async fn run_worker<S: TtsSynthesizer>(
    mut rx: mpsc::UnboundedReceiver<Job>,
    processor: FrameProcessor,
    synth: Arc<S>,
    cfg: SynthTtsConfig,
    generation: Arc<AtomicU64>,
    gen: u64,
) {
    use std::collections::VecDeque;
    let name = synth.name();
    let mut queue: VecDeque<Item> = VecDeque::new();
    let mut resampler: Option<(u32, StreamResampler)> = None;
    let mut rx_open = true;
    loop {
        if generation.load(Ordering::SeqCst) != gen {
            return; // interrupted: dropping the queue drops every receiver
        }
        // Take every job that is waiting; block only when there is nothing to do.
        if queue.is_empty() {
            if !rx_open {
                return;
            }
            match rx.recv().await {
                Some(j) => queue.push_back(match j { Job::Speak(t) => Item::Text(t), Job::Forward(f) => Item::Forward(f) }),
                None => return,
            }
        }
        while let Ok(j) = rx.try_recv() {
            queue.push_back(match j { Job::Speak(t) => Item::Text(t), Job::Forward(f) => Item::Forward(f) });
        }
        // Ask for audio: the front sentence always; with `prefetch`, the ones after it
        // too (up to `prefetch` ahead), so a slow start of sentence N+1 overlaps N's playback.
        let ahead = 1 + cfg.prefetch;
        let mut audio_items = 0;
        for i in 0..queue.len() {
            if audio_items >= ahead {
                break;
            }
            let kind = match &queue[i] {
                Item::Forward(_) => 0,
                Item::Audio { .. } => 1,
                Item::Text(_) => 2,
            };
            match kind {
                0 => continue,
                1 => audio_items += 1,
                _ => {
                    let Item::Text(t) = std::mem::replace(&mut queue[i], Item::Forward(Frame::llm_full_response_start())) else { unreachable!() };
                    match start_synth(synth.as_ref(), &cfg, t).await {
                        Some(item) => {
                            queue[i] = item;
                            audio_items += 1;
                        }
                        None => {
                            queue.remove(i);
                            let _ = processor.push_error(format!("{name} TTS: synthesis failed"), false).await;
                            break; // indices moved; redo next round
                        }
                    }
                }
            }
        }
        let Some(front) = queue.front_mut() else { continue };
        match front {
            Item::Forward(_) => {
                if let Some(Item::Forward(f)) = queue.pop_front() {
                    let _ = processor.push_frame(f, FrameDirection::Downstream).await;
                }
            }
            Item::Text(_) => {} // start_synth failed and removed it; loop again
            Item::Audio { chunks, .. } => {
                enum Got {
                    Chunk(Option<Result<bytes::Bytes>>),
                    Job(Option<Job>),
                }
                let got = tokio::select! {
                    biased;
                    item = chunks.chunks.recv() => Got::Chunk(item),
                    j = rx.recv(), if rx_open => Got::Job(j),
                };
                let item = match got {
                    Got::Job(Some(j)) => {
                        queue.push_back(match j { Job::Speak(t) => Item::Text(t), Job::Forward(f) => Item::Forward(f) });
                        continue;
                    }
                    Got::Job(None) => {
                        rx_open = false;
                        continue;
                    }
                    Got::Chunk(item) => item,
                };
                let Some(Item::Audio { text, started, chunks, first }) = queue.front_mut() else { continue };
                if generation.load(Ordering::SeqCst) != gen {
                    return;
                }
                let rate = chunks.rate;
                match item {
                    None => {
                        queue.pop_front();
                        continue;
                    }
                    Some(Err(e)) => {
                        log::error!("{name}: synthesis stream failed: {e}");
                        let _ = processor.push_error(format!("{name} TTS: {e}"), false).await;
                        queue.pop_front();
                        continue;
                    }
                    Some(Ok(bytes)) => {
                        let pcm: Vec<u8> = if rate == cfg.sample_rate {
                            bytes.to_vec()
                        } else {
                            if resampler.as_ref().map(|(r, _)| *r) != Some(rate) {
                                resampler = Some((rate, StreamResampler::new(rate, cfg.sample_rate, cfg.resampler_quality)));
                            }
                            let r = &mut resampler.as_mut().unwrap().1;
                            let f: Vec<f32> = bytes.chunks_exact(2).map(|b| i16::from_le_bytes([b[0], b[1]]) as f32 / 32768.0).collect();
                            r.process(&f)
                                .into_iter()
                                .flat_map(|x| ((x.clamp(-1.0, 1.0) * 32767.0) as i16).to_le_bytes())
                                .collect()
                        };
                        if pcm.is_empty() {
                            continue;
                        }
                        if *first {
                            *first = false;
                            log::info!("{name}: first audio {} ms after the sentence was queued: {:?}", started.elapsed().as_millis(), text);
                        }
                        let frame = Frame::output_audio_raw(AudioRawData::new(pcm, cfg.sample_rate, 1));
                        if processor.push_frame(frame, FrameDirection::Downstream).await.is_err() {
                            return;
                        }
                    }
                }
            }
        }
    }
}

#[async_trait]
impl<S: TtsSynthesizer> FrameHandler for SynthTtsHandler<S> {
    async fn on_process_frame(&self, processor: &FrameProcessor, frame: Frame, direction: FrameDirection) -> Result<()> {
        match &frame.inner {
            FrameInner::System(SystemFrame::Start(_)) => {
                processor.push_frame(frame, direction).await?;
                self.spawn_worker(processor).await;
            }

            FrameInner::Data(DataFrame::LLMText(text)) => {
                let sentences = {
                    let mut buf = self.text_buffer.lock().await;
                    buf.push_str(text);
                    if buf.len() < self.config.min_buffer_size && find_sentence_end(&buf).is_none() {
                        Vec::new()
                    } else {
                        extract_sentences(&mut buf, self.config.max_chunk_length)
                    }
                };
                for s in sentences {
                    let s = preprocess_for_tts(&s);
                    if !s.trim().is_empty() {
                        self.enqueue(processor, Job::Speak(s)).await;
                    }
                }
                processor.push_frame(frame, direction).await?;
            }

            FrameInner::Control(ControlFrame::LLMFullResponseEnd) if direction == FrameDirection::Downstream => {
                let tail = std::mem::take(&mut *self.text_buffer.lock().await);
                let tail = preprocess_for_tts(tail.trim());
                if !tail.is_empty() {
                    self.enqueue(processor, Job::Speak(tail)).await;
                }
                self.enqueue(processor, Job::Forward(frame)).await;
            }

            FrameInner::System(SystemFrame::Interruption) => {
                self.generation.fetch_add(1, Ordering::SeqCst);
                self.text_buffer.lock().await.clear();
                self.stop_worker().await;
                self.spawn_worker(processor).await;
                processor.push_frame(frame, direction).await?;
            }

            FrameInner::Control(ControlFrame::End { .. }) | FrameInner::System(SystemFrame::Cancel { .. }) => {
                self.generation.fetch_add(1, Ordering::SeqCst);
                self.stop_worker().await;
                processor.push_frame(frame, direction).await?;
            }

            _ => processor.push_frame(frame, direction).await?,
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::PassthroughHandler;
    use crate::services::tts::synth::{Pcm, PcmChunks};
    use bytes::Bytes;
    use std::sync::Mutex as StdMutex;
    use std::time::Duration;

    /// Streams `chunks` chunks of 20 ms at 24 kHz, `gap` apart; records when a
    /// receiver was dropped (the provider's stop signal).
    struct FakeSynth {
        chunks: usize,
        gap: Duration,
        rate: u32,
        dropped: Arc<AtomicU64>,
        spoken: Arc<StdMutex<Vec<String>>>,
    }

    #[async_trait]
    impl TtsSynthesizer for FakeSynth {
        fn name(&self) -> &'static str {
            "fake"
        }
        fn model(&self) -> String {
            "fake".into()
        }
        fn supports(&self, _: &str) -> bool {
            true
        }
        async fn synthesize(&self, _: &str, _: &str, _: &str, _: f32, _: u32) -> Result<Pcm> {
            unreachable!()
        }
        async fn synthesize_streaming(&self, text: &str, _: &str, _: &str, _: f32, _: u32) -> Result<PcmChunks> {
            self.spoken.lock().unwrap().push(text.to_string());
            let (tx, rx) = mpsc::channel(4);
            let (n, gap, rate, dropped) = (self.chunks, self.gap, self.rate, self.dropped.clone());
            tokio::spawn(async move {
                for _ in 0..n {
                    let bytes = vec![1u8; (rate as usize / 50) * 2];
                    tokio::select! {
                        r = tx.send(Ok(Bytes::from(bytes))) => if r.is_err() { dropped.fetch_add(1, Ordering::SeqCst); return; },
                    }
                    tokio::time::sleep(gap).await;
                    if tx.is_closed() {
                        dropped.fetch_add(1, Ordering::SeqCst);
                        return;
                    }
                }
            });
            Ok(PcmChunks { rate, channels: 1, chunks: rx })
        }
    }

    struct Rig {
        tts: FrameProcessor,
        seen: Arc<StdMutex<Vec<Frame>>>,
        dropped: Arc<AtomicU64>,
        spoken: Arc<StdMutex<Vec<String>>>,
    }

    async fn rig(chunks: usize, gap_ms: u64, rate: u32) -> Rig {
        let dropped = Arc::new(AtomicU64::new(0));
        let spoken = Arc::new(StdMutex::new(Vec::new()));
        let synth = FakeSynth { chunks, gap: Duration::from_millis(gap_ms), rate, dropped: dropped.clone(), spoken: spoken.clone() };
        let tts = SynthTtsHandler::new(synth, SynthTtsConfig { sample_rate: 24_000, min_buffer_size: 1, ..Default::default() })
            .into_processor();
        let sink = FrameProcessor::new("sink", Box::new(PassthroughHandler), false);
        tts.link(&sink);
        let seen = Arc::new(StdMutex::new(Vec::new()));
        let s = seen.clone();
        tts.on_after_push_frame(move |f| s.lock().unwrap().push(f.clone()));
        let _ = tts.process_frame(Frame::start(crate::frames::StartFrameData::default()), FrameDirection::Downstream).await;
        Rig { tts, seen, dropped, spoken }
    }

    fn names(r: &Rig) -> Vec<&'static str> {
        r.seen.lock().unwrap().iter().map(|f| f.name()).filter(|n| *n != "StartFrame").collect()
    }

    #[tokio::test]
    async fn sentences_are_spoken_in_order_and_the_end_follows_the_audio() {
        let r = rig(3, 5, 24_000).await;
        r.tts.process_frame(Frame::llm_text("Namaste, main Perry hoon. ".into()), FrameDirection::Downstream).await.unwrap();
        r.tts.process_frame(Frame::llm_text("Adi abhi busy hain".into()), FrameDirection::Downstream).await.unwrap();
        r.tts.process_frame(Frame::llm_full_response_end(), FrameDirection::Downstream).await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        let n = names(&r);
        let audio = n.iter().filter(|x| **x == "OutputAudioRawFrame").count();
        assert_eq!(audio, 6, "3 chunks per sentence, 2 sentences: {n:?}");
        assert_eq!(n.last(), Some(&"LLMFullResponseEndFrame"), "the end frame comes after the audio: {n:?}");
        assert_eq!(*r.spoken.lock().unwrap(), vec!["Namaste, main Perry hoon.".to_string(), "Adi abhi busy hain".to_string()]);
    }

    #[tokio::test]
    async fn interruption_stops_the_provider_and_drops_queued_sentences() {
        let r = rig(50, 20, 24_000).await; // 1 s of audio per sentence, slowly
        r.tts.process_frame(Frame::llm_text("Pehla lamba sentence hai. Doosra bhi hai. ".into()), FrameDirection::Downstream).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        r.tts.process_frame(Frame::interruption(), FrameDirection::Downstream).await.unwrap();
        let at_interrupt = names(&r).iter().filter(|x| **x == "OutputAudioRawFrame").count();
        tokio::time::sleep(Duration::from_millis(300)).await;
        let after = names(&r).iter().filter(|x| **x == "OutputAudioRawFrame").count();
        assert!(at_interrupt > 0 && at_interrupt < 50);
        assert_eq!(after, at_interrupt, "no audio after the interruption");
        assert_eq!(r.dropped.load(Ordering::SeqCst), 1, "the in-flight synthesis saw its receiver dropped");
        assert_eq!(r.spoken.lock().unwrap().len(), 1, "the queued second sentence was never synthesized");
        // A new reply after the interruption still works.
        r.tts.process_frame(Frame::llm_text("Haan boliye. ".into()), FrameDirection::Downstream).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(names(&r).iter().filter(|x| **x == "OutputAudioRawFrame").count() > after);
    }

    #[tokio::test]
    async fn a_provider_at_another_rate_is_resampled_to_the_output_rate() {
        let r = rig(10, 1, 16_000).await;
        r.tts.process_frame(Frame::llm_text("Ek. ".into()), FrameDirection::Downstream).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let frames = r.seen.lock().unwrap();
        let mut bytes = 0;
        for f in frames.iter() {
            if let FrameInner::Data(DataFrame::OutputAudioRaw(a)) = &f.inner {
                assert_eq!(a.sample_rate, 24_000);
                bytes += a.audio.len();
            }
        }
        // 200 ms at 24 kHz = 9600 B; the resampler holds a little back.
        assert!((7000..=9700).contains(&bytes), "{bytes}");
    }
}
