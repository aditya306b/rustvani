//! Check one piece of the Plivo agent in isolation, like ../voice-agent/tools/*_test.py.
//!
//!   rv_check gemini ["prompt"]          Gemini via the OpenAI-compatible endpoint, as OpenAILLMHandler calls it
//!   rv_check pocket "text" out.wav      Pocket TTS through the bridge (POCKET_URL, default 127.0.0.1:7395)
//!   rv_check vartaloop "text" out.wav   Vartaloop TTS (VARTALOOP_API_KEY)
//!   rv_check plivo-stt in.wav           Plivo STT (PLIVO_AUTH_ID/PLIVO_AUTH_TOKEN) through the real SttService
//!   rv_check soniox-stt in.wav          Soniox STT (SONIOX_API_KEY, SONIOX_REGION) through the real SttService
//!
//! The STT checks drive the provider through rustvani's STT core exactly as a call does:
//! StartFrame, VADUserStartedSpeaking, the audio at real-time pace, VADUserStoppedSpeaking,
//! then print every transcript and the stop frame's bundled text, with timings.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::StreamExt;
use rustvani::audio_process::resamplers::{ResamplerQuality, StreamResampler};
use rustvani::frames::{DataFrame, FrameProcessor, PassthroughHandler, StartFrameData};
use rustvani::services::stt::{PlivoSttConfig, PlivoSttHandler, SonioxRegion, SonioxSttConfig, SonioxSttHandler};
use rustvani::services::tts::{PocketTts, PocketTtsConfig, TtsSynthesizer, VartaloopTts, VartaloopTtsConfig};
use rustvani::{Frame, FrameDirection, FrameInner, SystemFrame};

fn env(k: &str) -> String {
    std::env::var(k).unwrap_or_default()
}

fn read_wav_16k(path: &str) -> Vec<i16> {
    let mut r = hound::WavReader::open(path).expect("open wav");
    let spec = r.spec();
    let ch = spec.channels as usize;
    let raw: Vec<i16> = r.samples::<i16>().map(|s| s.unwrap()).collect();
    let mono: Vec<f32> = raw.chunks(ch).map(|c| c.iter().map(|x| *x as f32).sum::<f32>() / ch as f32 / 32768.0).collect();
    let mut out = if spec.sample_rate == 16_000 {
        mono
    } else {
        let mut rs = StreamResampler::new(spec.sample_rate, 16_000, ResamplerQuality::High);
        let mut v = rs.process(&mono);
        v.extend(rs.flush());
        v
    };
    out.extend(std::iter::repeat(0.0).take(16_000 / 2)); // half a second of silence after
    out.iter().map(|x| (x.clamp(-1.0, 1.0) * 32767.0) as i16).collect()
}

fn write_wav(path: &str, pcm: &[u8], rate: u32) {
    let spec = hound::WavSpec { channels: 1, sample_rate: rate, bits_per_sample: 16, sample_format: hound::SampleFormat::Int };
    let mut w = hound::WavWriter::create(path, spec).expect("create wav");
    for c in pcm.chunks_exact(2) {
        w.write_sample(i16::from_le_bytes([c[0], c[1]])).unwrap();
    }
    w.finalize().unwrap();
}

async fn tts(synth: &dyn TtsSynthesizer, text: &str, out: &str) {
    let t = Instant::now();
    let mut s = synth.synthesize_streaming(text, "hi", "", 1.0, 24_000).await.expect("synthesize");
    let mut first = None;
    let mut pcm = Vec::new();
    while let Some(c) = s.chunks.recv().await {
        let c = c.expect("chunk");
        first.get_or_insert(t.elapsed());
        pcm.extend_from_slice(&c);
    }
    let took = t.elapsed().as_secs_f64();
    let audio = pcm.len() as f64 / 2.0 / s.rate as f64;
    write_wav(out, &pcm, s.rate);
    println!(
        "{}: {:.2}s of audio at {} Hz in {:.2}s (first chunk after {:.0} ms, real-time factor {:.2}) → {out}",
        synth.name(),
        audio,
        s.rate,
        took,
        first.map(|d| d.as_secs_f64() * 1000.0).unwrap_or(-1.0),
        if audio > 0.0 { took / audio } else { 0.0 }
    );
}

async fn stt(processor: FrameProcessor, wav: &str) {
    let samples = read_wav_16k(wav);
    let sink = FrameProcessor::new("sink", Box::new(PassthroughHandler), false);
    processor.link(&sink);
    let t0 = Instant::now();
    let seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let s = seen.clone();
    processor.on_after_push_frame(move |f| {
        let at = t0.elapsed().as_millis();
        match &f.inner {
            FrameInner::Data(DataFrame::Transcription(td)) => {
                let line = format!("{at:>6} ms  {} transcript: {}", if td.finalized { "final  " } else { "interim" }, td.text);
                println!("{line}");
                s.lock().unwrap().push(line);
            }
            FrameInner::System(SystemFrame::VADUserStoppedSpeaking { transcript, .. }) => {
                let line = format!("{at:>6} ms  stop released, bundled text: {:?}", transcript.as_ref().map(|t| t.text.clone()));
                println!("{line}");
                s.lock().unwrap().push(line);
            }
            FrameInner::System(SystemFrame::Error(e)) => println!("{at:>6} ms  ERROR {e:?}"),
            _ => {}
        }
    });
    processor.process_frame(Frame::start(StartFrameData::default()), FrameDirection::Downstream).await.unwrap();
    tokio::time::sleep(Duration::from_millis(800)).await; // let the socket open
    processor.process_frame(Frame::vad_user_started_speaking(0.2, 0.0), FrameDirection::Downstream).await.unwrap();
    let start = Instant::now();
    for (i, chunk) in samples.chunks(320).enumerate() {
        let bytes: Vec<u8> = chunk.iter().flat_map(|x| x.to_le_bytes()).collect();
        processor.process_frame(Frame::input_audio(bytes, 16_000, 1), FrameDirection::Downstream).await.unwrap();
        let target = start + Duration::from_millis(20 * (i as u64 + 1));
        tokio::time::sleep_until(target.into()).await;
    }
    let stop_at = t0.elapsed().as_millis();
    println!("{stop_at:>6} ms  VAD stop sent (audio was {:.1} s)", samples.len() as f64 / 16_000.0);
    processor.process_frame(Frame::vad_user_stopped_speaking(0.6, 0.0), FrameDirection::Downstream).await.unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    processor.process_frame(Frame::end(), FrameDirection::Downstream).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    if seen.lock().unwrap().iter().all(|l| !l.contains("stop released")) {
        println!("FAIL: the stop was never released");
        std::process::exit(1);
    }
}

async fn gemini(prompt: &str) {
    let key = env("GEMINI_API_KEY");
    let body = serde_json::json!({
        "model": std::env::var("LLM_MODEL").unwrap_or_else(|_| "gemini-2.5-flash".into()),
        "messages": [
            {"role": "system", "content": "You are a phone assistant. Reply in one short sentence of Roman-script Hinglish."},
            {"role": "user", "content": prompt}
        ],
        "stream": true,
        "temperature": 0.6,
        "reasoning_effort": "none",
    });
    let t = Instant::now();
    let r = reqwest::Client::new()
        .post("https://generativelanguage.googleapis.com/v1beta/openai/chat/completions")
        .bearer_auth(key)
        .json(&body)
        .send()
        .await
        .expect("request");
    let status = r.status();
    if !status.is_success() {
        println!("HTTP {status}: {}", r.text().await.unwrap_or_default());
        std::process::exit(1);
    }
    let mut stream = r.bytes_stream();
    let mut first = None;
    let mut text = String::new();
    let mut buf = String::new();
    while let Some(chunk) = stream.next().await {
        buf.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
        while let Some(i) = buf.find('\n') {
            let line = buf[..i].trim().to_string();
            buf.drain(..=i);
            if let Some(data) = line.strip_prefix("data:") {
                let data = data.trim();
                if data == "[DONE]" {
                    continue;
                }
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(data) {
                    if let Some(c) = v["choices"][0]["delta"]["content"].as_str() {
                        first.get_or_insert(t.elapsed());
                        text.push_str(c);
                    }
                }
            }
        }
    }
    println!(
        "gemini: first token after {:.0} ms, done after {:.0} ms: {text:?}",
        first.map(|d| d.as_secs_f64() * 1000.0).unwrap_or(-1.0),
        t.elapsed().as_secs_f64() * 1000.0
    );
}

/// Speaks `lines` one after another as a call would, and prints when each sentence's
/// first audio arrived and whether playback (real time from the first chunk) would have
/// had a hole. `session`: one warm socket with the next sentence queued at once;
/// otherwise a new socket per sentence, strictly in turn (the old behaviour).
async fn vartaloop_compare(session: bool, rate: u32, lines: &[&str]) {
    let cfg = VartaloopTtsConfig { api_key: env("VARTALOOP_API_KEY"), sample_rate: rate, digits: Some("en".into()),
        voice: std::env::var("TTS_VOICE").unwrap_or_else(|_| "hx_bela".into()), ..Default::default() };
    let synth: Box<dyn TtsSynthesizer> = if session {
        Box::new(rustvani::services::tts::VartaloopSession::start(cfg.clone()).expect("session"))
    } else {
        Box::new(VartaloopTts::new(cfg.clone()).expect("tts"))
    };
    if session {
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await; // as at call start: connected before the first reply
    }
    let t0 = Instant::now();
    let mut playout_end: Option<f64> = None;
    let mut gaps = Vec::new();
    let mut receivers = Vec::new();
    if session {
        for l in lines {
            receivers.push((l.to_string(), Instant::now(), synth.synthesize_streaming(l, "hi", "", 1.0, rate).await.expect("synth")));
        }
    }
    for (i, l) in lines.iter().enumerate() {
        let (text, asked, mut rx) = if session {
            receivers.remove(0)
        } else {
            (l.to_string(), Instant::now(), synth.synthesize_streaming(l, "hi", "", 1.0, rate).await.expect("synth"))
        };
        let mut first = None;
        let mut bytes = 0usize;
        while let Some(c) = rx.chunks.recv().await {
            let c = c.expect("chunk");
            let now = t0.elapsed().as_secs_f64();
            if first.is_none() {
                first = Some(asked.elapsed().as_millis());
            }
            let d = c.len() as f64 / (rx.rate as f64 * 2.0);
            let start = match playout_end {
                Some(e) if e > now => e,
                Some(e) => {
                    if i > 0 || bytes > 0 {
                        gaps.push(((now - e) * 1000.0).round() as u64);
                    }
                    now
                }
                None => now,
            };
            playout_end = Some(start + d);
            bytes += c.len();
        }
        println!("  s{i}: first audio {} ms after asked, {:.2} s audio, rate {}: {:?}", first.unwrap_or(0), bytes as f64 / (rate as f64 * 2.0), rx.rate, text);
    }
    println!("{}: playback holes (ms): {:?}", if session { "warm session + queue-ahead" } else { "new socket per sentence" }, gaps);
}

#[tokio::main]
async fn main() {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("warn")).init();
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("gemini") => gemini(args.get(2).map(String::as_str).unwrap_or("Hello, Adi se baat ho sakti hai?")).await,
        Some("pocket") => {
            let p = PocketTts::new(PocketTtsConfig { base_url: std::env::var("POCKET_URL").unwrap_or_else(|_| "http://127.0.0.1:7395".into()), ..Default::default() });
            println!("bridge: {}", p.health().await.expect("bridge health"));
            tts(&p, &args[2], &args[3]).await
        }
        Some("vartaloop") => {
            let v = VartaloopTts::new(VartaloopTtsConfig { api_key: env("VARTALOOP_API_KEY"), ..Default::default() }).expect("VARTALOOP_API_KEY");
            tts(&v, &args[2], &args[3]).await
        }
        Some("vartaloop-compare") => {
            let rate: u32 = args.get(2).and_then(|r| r.parse().ok()).unwrap_or(8000);
            let lines = ["Namaste!", "Main Adi ki AI assistant bol rahi hoon.", "Ji, bataiye, kya message hai?"];
            vartaloop_compare(false, rate, &lines).await;
            vartaloop_compare(true, rate, &lines).await;
        }
        Some("plivo-stt") => {
            let h = PlivoSttHandler::new(PlivoSttConfig { auth_id: env("PLIVO_AUTH_ID"), auth_token: env("PLIVO_AUTH_TOKEN"), interim_results: true, ..Default::default() });
            stt(h.into_processor(), &args[2]).await
        }
        Some("soniox-stt") => {
            let h = SonioxSttHandler::new(SonioxSttConfig {
                api_key: env("SONIOX_API_KEY"),
                region: SonioxRegion::parse(&std::env::var("SONIOX_REGION").unwrap_or_else(|_| "in".into())),
                interim_results: true,
                ..Default::default()
            });
            stt(h.into_processor(), &args[2]).await
        }
        _ => {
            eprintln!("usage: rv_check gemini|pocket|vartaloop|plivo-stt|soniox-stt ...");
            std::process::exit(2);
        }
    }
}
