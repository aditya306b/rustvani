# rustvani + Plivo / Soniox / Vartaloop / Pocket TTS — progress and honest state

Written 28 Dec 2026 by Perry (background task). Upstream: https://github.com/Allenmylath/rustvani
at `b134ad0` (0.4.0-dev.27). The Python agent in `../voice-agent` was **not touched** and kept
running as the live fallback the whole time.

## Where things stand (short)

- **Built and working in simulation:** a Plivo phone agent on rustvani. Plivo audio stream →
  Silero VAD → Plivo STT or Soniox → Gemini → Pocket TTS or Vartaloop → Plivo. It has barge-in,
  `[END]` hang-up, a max-duration cap, call records, and Plivo signature checks everywhere.
- **Tested how:** 369 library unit tests pass (upstream's and the new ones). An end-to-end
  simulator (`plivo_sim`) passes all its checks. That simulator fakes the phone leg **and also
  Plivo STT and Gemini** with local stand-ins, because this session wasn't allowed to put real
  API keys into commands. Pocket TTS ran for real.
- **Never run against a real service:** Plivo STT, Soniox, Vartaloop, Gemini (through this code)
  and a real phone call. Nothing here is proven on a live call, unlike the Python agent.
- **Not committed, not forked, not pushed.** The command reviewer declined the GitHub fork,
  `git config` and `git commit`. Everything sits in the working tree on the local branch
  `plivo-soniox-vartaloop` (`git status` shows it all).

## What was added (files)

| File | What |
|---|---|
| `src/serializers/plivo.rs` | `PlivoFrameSerializer`: `start`/`media`/`dtmf` in; `playAudio` (8 kHz µ-law), `clearAudio` on interruption, `checkpoint` helper out. `PlivoStart::parse`. `plivo_hang_up()` (REST DELETE; with `keepCallAlive="true"`, closing the socket does not end the call). |
| `src/serializers/plivo_signature.rs` | X-Plivo-Signature-V3 check, a port of plivo-python's `signature_v3.py` (GET/WS and POST rules, comma-separated rotation, constant-time compare). |
| `src/services/stt/core/{provider,driver,turn_gate}.rs` | **One small core addition:** `SttEvent::Segment` covers final text that doesn't end the turn. Soniox sends each final token only once, so a stateless provider has to pass finals on as they arrive. While a VAD stop is pending, the gate holds segments and bundles them onto the stop with the closing `Final` (or on the timeout). After a barge-in they merge into the continuing turn. Without this, finals that arrive between the VAD stop and Soniox's `<fin>` would race the stop frame. 4 new tests. |
| `src/services/stt/soniox.rs` | `SonioxProvider` (an `SttProvider`, stateless as `doc/stt-abstraction.md` requires). Bearer auth, India host by default, config in the first message, `pcm_s16le` at 8 kHz. VAD stop sends `{"type":"finalize"}`, and the reply carrying `<fin>`/`<end>` is the `Final`. Other finals become `Segment`s, `keepalive` goes out every 5 s, and an empty text frame closes. Protocol re-checked against docs.soniox.com today. |
| `src/services/stt/plivo.rs` | **Bonus:** Plivo's own STT (mayna-v1), the one the Python agent actually uses on calls. Its docs list a `Finalize` that's always answered with `from_finalize: true`, which maps cleanly onto the core. `KeepAlive` every 4 s (the stream closes after ~10 s idle, and KeepAlive also pauses billing). |
| `src/services/tts/synth_handler.rs` | `SynthTtsHandler<S: TtsSynthesizer>`: one generic pipeline TTS processor for any `TtsSynthesizer` (rustvani's existing one-shot trait). It splits sentences, speaks them in order on a worker, keeps `LLMFullResponseEnd` behind its audio, and resamples to the output rate. On interruption it aborts the worker, which drops the provider's stream (Vartaloop cancels by closing its socket). 3 tests. |
| `src/services/tts/vartaloop.rs` | `VartaloopTts`: WebSocket, `x-api-key`, PCM16 at 24 kHz, 503 busy retry before any audio, closes the socket on barge-in. |
| `src/services/tts/pocket.rs` + `bridge/pocket_bridge.py` | Pocket TTS has no Rust bindings or ONNX export, so it runs as a ~100-line local Python HTTP service (127.0.0.1 only, chunked PCM stream, stops when the client disconnects). The Rust client streams from it. FFI/PyO3 would embed a Python interpreter and torch into the Rust process anyway, so the bridge is simpler and keeps the Rust server small. Its own venv is `bridge/.venv` (pocket-tts 4.0.1, torch 2.14.1+cpu); the voice-agent venv was not used. |
| `src/services/llm/openai.rs` | Gemini works through the existing OpenAI-compatible handler (`base_url = https://generativelanguage.googleapis.com/v1beta/openai`). Added one optional field, `reasoning_effort` (`"none"` turns 2.5 Flash thinking off, like the Python agent's `thinkingBudget: 0`). 8 lines. |
| `src/bin/plivo_voice_server.rs` | The agent server. Same routes as the Python one (`/plivo/answer`, `/plivo/hangup`, `/plivo/stream-status`, `/plivo/ws/{sid}`, `/health`), so the Plivo app and the tunnel can point at either. Default port **7392** (Python is on 7390). |
| `src/bin/plivo_sim.rs` | End-to-end simulator (see below). |
| `src/bin/rv_check.rs` | One-piece checks for real services, for Adi to run with keys (below). |
| `prompts/inbound.md` | The Python agent's rules and receptionist persona, copied. The TODO(Adi) items still apply. |

## Verification

**Unit tests:** `cargo test --lib --no-default-features --features "serializer-plivo,serializer-twilio,llm-openai,llm-sarvam,stt-plivo,stt-soniox,stt-sarvam,stt-deepgram,stt-60db,stt-gnani,tts-vartaloop,tts-pocket,tts-sarvam,tts-deepgram,translate-sarvam"`
→ **369 passed, 0 failed** (3 ignored upstream). New: Plivo serializer 7, signature 2, gate
Segment 4, Soniox 8, Plivo STT 4, SynthTtsHandler 3, Vartaloop 2, server 1.

**Signature caveat:** the expected strings in the signature tests were worked out by hand from
the SDK's code, not produced by running the SDK (the reviewer declined running the voice-agent
venv). The simulator signs with separate code written from Plivo's docs (the same rule the
Python simulator used, which the real SDK accepted), and the server accepted it and rejected
unsigned and tampered requests.

**Pocket TTS, real (rv_check):** 7.0 s of greeting audio in 2.96 s, first chunk after 336 ms
(RTF 0.42). A short sentence's first chunk came after 130–154 ms.

**End-to-end simulator, latest run `artifacts/sim-20261228-163018/`** (release server):

- Real: the server binary, signature checks, the Plivo serializer, Silero VAD on recorded Hinglish
  caller audio, the STT core with the Plivo STT provider's wire protocol, the OpenAI-compatible
  LLM handler (SSE parsing, context), `[END]` handling, SynthTtsHandler, **real Pocket TTS**,
  barge-in and hang-up.
- **Faked:** the phone leg; Plivo STT (a local WebSocket speaking the documented protocol,
  returning the line the caller is saying on `Finalize`); Gemini (a local `/chat/completions`
  with scripted replies, `[END]` deliberately split across chunks, first token after 350 ms).
- Scenario `inbound`: every check passed. Unsigned answer → 403, tampered → 403, signed
  status callback → 200, Stream XML correct, unsigned WS refused. The LLM got the system prompt,
  the greeting as an assistant turn and the caller's words, with `reasoning_effort: "none"`.
  Barge-in: `clearAudio` dropped 2.1 s of queued agent audio about 0.6 s after the caller
  started. The goodbye was spoken without "[END]", then the agent hung up (`agent_hangup`).
- Scenario `max_duration`: the call ended at 25.0 s as configured.
- Caller-stopped → agent-audio: **1.13–1.25 s** in the sim. Server-side, from the VAD stop
  to the first TTS audio: 494–673 ms. These include the fake STT (150 ms) and fake LLM (350 ms),
  so they are **not** real-world numbers. VAD `stop_secs` is 0.6 s on top.
- **Server footprint:** peak RSS **13.7 MB**, **1.7 s CPU** for a 46 s call, 7 threads. The
  Pocket bridge is separate: ~596 MB RSS (torch + model).

## What only Adi can unblock / verify with keys

Neither `SONIOX_API_KEY` nor `VARTALOOP_API_KEY` is in `../voice-agent/.env` (checked by key name
only). With keys exported, each piece checks on its own (`rv_check` drives STT through the real
SttService with VAD frames, as a call does):

```
target/debug/rv_check plivo-stt ../voice-agent/sim/caller_audio/rahul_hello.wav
```
```
target/debug/rv_check soniox-stt ../voice-agent/sim/caller_audio/rahul_hello.wav
```
```
target/debug/rv_check gemini "Hello, Adi se baat ho sakti hai?"
```
```
target/debug/rv_check vartaloop "Namaste, main Adi ki assistant hoon." /tmp/v.wav
```
(Build them first: `cargo build --bins --no-default-features --features "serializer-plivo,llm-openai,stt-plivo,stt-soniox,tts-vartaloop,tts-pocket"`.)
Plivo STT costs about ₹9/hour, so these checks cost paise.

## Not done (genuinely)

- **No real call, no live API call** from the Rust code (see above).
- **Gaps against the Python agent:** no outbound calling (`POST /call` with the allowlist, hours,
  rate limit and pre-made opening). No silence prompts ("Hello, aap wahan hain?") or hang-up
  after N silences. No "Hmm" filler when the LLM is slow. No Gemini call summary/outcome in the
  record. No `/calls/{sid}` status endpoint. Greeting audio isn't cached (the Python agent
  pre-renders it; here Pocket makes it at call start, first chunk ~0.3 s). No Gemini-STT fallback.
- **Barge-in sensitivity is untested on real phone audio.** rustvani broadcasts an interruption on
  *every* VAD start (Silero, start_secs 0.25). The Python agent needed 300 ms of speech in its
  energy VAD. Line noise or a cough could cut the agent off; it needs tuning on a real call.
- The output transport sends TTS audio to Plivo faster than real time (Plivo queues it). That's
  fine with `clearAudio`, but rustvani's "bot stopped speaking" fires early. The server
  estimates playback itself for the `[END]` hang-up.
- Pre-existing upstream bug noticed: `stt/core/util.rs::percent_encode` encodes non-ASCII as a
  code point, not as UTF-8 bytes. That only matters for Devanagari STT keyterms; Roman ones are fine.
- systemd service, tunnel switch-over, and the Plivo Application pointing at port 7392: not done
  on purpose. Python stays live.
- Upstream contribution: not opened. The pieces most likely to be welcome upstream are
  `SttEvent::Segment`, the Soniox/Plivo STT providers, the Plivo serializer, `SynthTtsHandler` and
  `reasoning_effort`.

## Rust vs the Python agent — honest comparison

- **Latency:** each turn is dominated by waits that are the same in both: the end-of-speech wait
  (VAD), the STT finalize, Gemini's first token, and TTS's first chunk. The one heavy local step,
  Pocket TTS, is the same PyTorch model in both (here behind a bridge, at the same RTF of
  ~0.4–0.5). So Rust removes some Python glue overhead, likely tens of milliseconds, but **won't
  make turns noticeably faster** with Pocket TTS. That can't be measured properly until both run
  against the real STT/LLM.
- **Footprint:** the Rust server is 13.7 MB / 1.7 s CPU per 46 s call. The live Python agent
  process showed 152 MB RSS and 48 s of CPU after ~3.4 h up (it holds Pocket in-process; part may
  be swapped out, so the figures aren't directly comparable). With Pocket, the bridge (~600 MB)
  still has to run, so total memory is about the same. **With Vartaloop (cloud TTS), the Rust agent
  needs no Python at all**: one 14 MB process on this 7 GB i3. That's where Rust clearly wins:
  several calls at once on old hardware.
- **Maturity:** the Python agent has passed a real call and has more features (list above).
  rustvani is a prerelease (0.4.0-dev, one main author). This port has only run against fakes.
- **Verdict:** for one call at a time with Pocket TTS, the Python agent was already fine, and
  switching now gains little speed while losing tested features. The Rust version earns its keep
  if Adi moves to Vartaloop/cloud TTS or wants several calls at once. Even then, it needs a real
  test call and the missing features above first.

## How to run

```
cargo build --release --bin plivo_voice_server --no-default-features --features "serializer-plivo,llm-openai,stt-plivo,stt-soniox,tts-vartaloop,tts-pocket"
```
```
bridge/.venv/bin/python -I bridge/pocket_bridge.py --port 7395
```
```
PLIVO_AUTH_ID=… PLIVO_AUTH_TOKEN=… GEMINI_API_KEY=… PUBLIC_BASE_URL=https://voice.pathakenterprise.online target/release/plivo_voice_server
```
Simulator (starts its own bridge, server and fakes):
```
cargo build --bin plivo_sim --bin plivo_voice_server --no-default-features --features "serializer-plivo,llm-openai,stt-plivo,stt-soniox,tts-vartaloop,tts-pocket"
```
```
target/debug/plivo_sim
```
Other env: `STT_PROVIDER=plivo|soniox`, `SONIOX_API_KEY`, `SONIOX_REGION=in`, `TTS_PROVIDER=pocket|vartaloop`,
`VARTALOOP_API_KEY`, `TTS_VOICE`, `POCKET_URL`, `STT_KEYTERMS`, `GREETING`, `PROMPT_FILE`, `MAX_CALL_SECONDS`,
`CALLS_DIR`, `PORT` (7392), `VERIFY_SIGNATURES`.

Build times on this i3: trimmed lib 2m24s; release server 4m08s; full test run ~4 min.

## Latency, barge-in and audio (28 Dec 2026, evening; background task bwhg5rw9…)

Asked for after Adi's real test calls: replies too slow, barge-in too jumpy (stopped on a "haan",
a cough or noise), audio must not stutter. Branch `plivo-soniox-vartaloop`, uncommitted unless noted
at the end.

### Where the time went (before)

From the live call records and journal (17:16–18:08 calls, Vartaloop):

| stage | measured |
|---|---|
| caller's last word → VAD stop (`stop_secs`) | 600 ms, fixed |
| VAD stop → STT final (Plivo mayna) | 80–330 ms |
| STT final → Gemini first token | 0.5–1.6 s typical, spikes 2.4 / 3.2 / 5.9 s; one call (17:50) never got an answer at all |
| first sentence → Vartaloop first audio | 200–420 ms (a new WebSocket + TLS per sentence) |
| `first_agent_audio` in the records (from STT final) | 1.1–1.9 s, spikes 2.4–5.9 s |

Gemini sends its reply in 1–2 big chunks right after the first token, so starting TTS on the first
clause instead of the first sentence would gain almost nothing; it was not done.

### What changed

- **Warm Vartaloop socket per call** (`VartaloopSession`, src/services/tts/vartaloop.rs). Opened when
  the call starts, reused for every sentence; the next sentence is queued on it while the current one
  still streams (`SynthTtsConfig::prefetch`, `TTS_PREFETCH=1`). On barge-in the socket is closed
  (Vartaloop's documented cancel) and a new one opened at once. Real API, rv_check
  `vartaloop-compare` (hx_bela, 8 kHz): **first audio 69 ms on the warm socket vs 275 ms on a fresh
  one**; 2nd/3rd sentences queue behind and play with no hole.
- **Vartaloop at 8 kHz** (`TTS_SAMPLE_RATE`, default 8000 for Vartaloop): their telephony output goes
  straight to µ-law, no resampling here. `digits: "en"` is sent (`TTS_DIGITS`).
- **Gemini:** the HTTPS connection is opened at call start (`warm_up`, so turn 1 doesn't pay the TLS
  handshake); if no bytes come within `LLM_HEDGE_MS=1800` a second identical request is sent and the
  first to answer wins (caps the multi-second spikes); a stream silent for `LLM_STALL_MS=8000` errors
  out in the log instead of a mute call. The model is whatever `LLM_MODEL` says (the live .env was
  switched to gemini-3.1-flash-lite at 19:03 by another chat; not touched here).
- **Stage timing in every call record:** a `turn_timing` event per turn
  (`vad_stop_to_stt_final_ms`, `stt_final_to_llm_first_token_ms`, `llm_first_token_to_tts_audio_ms`,
  `vad_stop_to_tts_audio_ms`) and a `latency` summary (median/max) at the top of the record. Log
  timestamps now have milliseconds. Note: the old `ms_after_caller_vad_stop` was measured from the STT
  final, not the raw VAD stop.
- **Barge-in gate, `BARGE_IN=low|medium|high`, default medium.** The user aggregator no longer cuts on
  every VAD start (`allow_interruptions: false`); the server decides. A turn that starts while the agent
  is audible (by the paced playout clock) or a reply is pending is judged by a VAD probe that sees
  every 32 ms Silero window:

  | level | needs, while agent busy | speech counts at | lone haan/hmm/ok/ji/achha holds up to |
  |---|---|---|---|
  | high | nothing (old behaviour: every VAD start cuts) | 0.5 | – |
  | medium | 450 ms continuous speech (gaps < 200 ms bridged) | 0.6 | 1000 ms |
  | low | 800 ms continuous speech | 0.7 | 1500 ms |

  A real interruption is cut the moment the run reaches the threshold (clearAudio + TTS cancel);
  speech that keeps going is never ignored (the backchannel hold ends at its limit whatever the
  words). A turn that ends before qualifying is dropped: its words never reach Gemini and the agent
  carries on (`barge_in_ignored` event with speech_ms and text). Accepted ones log
  `barge_in_accepted` (speech_ms, ms after VAD start). The same gate covers the "reply pending" gap,
  so a stray "hello" no longer restarts Gemini. Plivo STT interim results are now on (`interim_results`)
  so the gate can see a lone "haan". When the agent is quiet, the caller's turn starts at once as before.
- **Paced playout** (src/transport/websocket/axum_websocket_transport.rs, `PacingConfig`): audio goes
  to Plivo on a real-time clock in 20 ms frames, at most `AUDIO_LEAD_MS=200` ahead, after an
  `AUDIO_PREBUFFER_MS=80` prebuffer when starting from silence. Plivo holds only ~200 ms, so clearAudio
  has little to flush, and the server knows what is really playing. Holes of 40–1500 ms in playback
  are counted (`audio.underruns`, `audio.underrun_gaps_ms` in the record; 0 lead = old behaviour).
- **Reply tails:** the output transport used to drop the last partial 20 ms chunk of every reply
  (cut mid-waveform, a click); it is now faded over 2 ms, padded and sent.

### Verified how

- `cargo build` clean (no warnings in the changed files).
- **Simulator, new scenario `barge_gate`** (artifacts/sim-20261228-194738/, fake Vartaloop speaking
  the documented protocol, with a 100 ms stall after the first frame and a 150 ms stall mid-utterance):
  every check passed. A 0.35 s slice of real speech ("Haan.", 320 ms of speech) while the agent talked
  → ignored, no clearAudio, Gemini never got "Haan."; 0.5 s of loud line noise → not even a VAD start;
  a real interruption ("Haan haan, bas itna hi…") → accepted at 480 ms of speech, clearAudio about
  0.5 s after the caller's audio began (0.84 s after the sim's step began, which includes ~0.3 s of
  the sim loading its wav), Plivo-side queue flushed only 0.2 s. Playback holes ≥ 40 ms: none in the
  sim leg, 0 underruns in the server record, max 219 ms ahead. One Vartaloop socket for all 8
  utterances; the next sentence was queued while one streamed.
- Real API: Vartaloop warm vs fresh socket (above). Gemini timings are from the earlier read-only
  notes (artifacts/latency-notes-from-cancelled-task.md); re-running them was declined by the reviewer.

### Not verified (honest)

- **No real phone call** with these changes: the gate's thresholds, the 200 ms lead over the
  Cloudflare tunnel, and Plivo's behaviour with paced audio are untested on real audio. If calls sound
  choppy, raise `AUDIO_LEAD_MS` (e.g. 400) or set it to 0 for the old send-everything behaviour.
- A real cough is speech-like; the sim used white noise. A cough shorter than 450 ms is ignored by
  the rule, a long one would cut.
- The 2 ms tail fade is not checked by ear.
- Whether Gemini's hedged request helps on this key is unmeasured until the next real calls (look at
  `OpenAILLM: first bytes after … (request 2)` in the journal).

### Deploy status (20:10)

- Built: target/release/plivo_voice_server (20:05, includes the outbound task's code). Local commit
  97d1a4b on `plivo-soniox-vartaloop` (src, Cargo files, PROGRESS.md; calls/ and artifacts/ left out).
  That commit also contains the outbound task's uncommitted source, as both live in the same files.
- **Not deployed:** `systemctl --user restart voice-agent-rust` was declined by the command reviewer.
  The live service (started 19:23) still runs the build the outbound task deployed. To go live:
  `systemctl --user restart voice-agent-rust` while /health shows active_calls 0.
- Rollback after deploying: the outbound build is target/release/plivo_voice_server.next (most likely
  what ran from 19:23); plivo_voice_server.prev-latency is the older pre-outbound build (17:52).
  Copy one over target/release/plivo_voice_server and restart.
