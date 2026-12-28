"""Pocket TTS bridge: Kyutai Pocket TTS (pure PyTorch, no Rust bindings) behind a tiny local HTTP
service, so rustvani's `PocketTts` synthesizer can stream from it.

  POST /tts   {"text": "...", "voice": "alba"}  ->  200, chunked body of raw PCM16 LE mono at
              /health's sample_rate (24000), streamed as the model generates it. Closing the
              connection stops generation (that is how barge-in cancels).
  GET  /health -> {"ok": true, "sample_rate": 24000, "model": ..., "voices": [...], "load_seconds": ...}

Binds 127.0.0.1 only. One generation at a time (the model is not thread-safe); a second request
waits. Run:
  bridge/.venv/bin/python -I bridge/pocket_bridge.py --port 7395 --model english_18m_refl_2026-10 --voice alba
"""
import argparse
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import numpy as np
import torch
from pocket_tts import TTSModel

torch.set_num_threads(1)  # measured fastest on this 4-thread i3 for the Python agent

ARGS = None
MODEL = None
VOICES: dict = {}
LOCK = threading.Lock()
LOAD_SECONDS = 0.0


def voice_state(name: str):
    if name not in VOICES:
        VOICES[name] = MODEL.get_state_for_audio_prompt(name)
    return VOICES[name]


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # quiet; one line per synthesis instead
        pass

    def _json(self, code: int, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/health":
            self._json(200, {"ok": True, "sample_rate": MODEL.sample_rate, "model": ARGS.model,
                             "voices": sorted(VOICES), "load_seconds": round(LOAD_SECONDS, 1)})
        else:
            self._json(404, {"error": "not found"})

    def do_POST(self):
        if self.path != "/tts":
            self._json(404, {"error": "not found"})
            return
        try:
            req = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))) or b"{}")
            text = str(req.get("text", "")).strip()
            voice = str(req.get("voice") or ARGS.voice)
        except Exception as e:
            self._json(400, {"error": f"bad request: {e}"})
            return
        if not text:
            self._json(400, {"error": "empty text"})
            return
        stop = threading.Event()
        self.send_response(200)
        self.send_header("Content-Type", "audio/L16; rate=%d; channels=1" % MODEL.sample_rate)
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        t0 = time.perf_counter()
        first = None
        sent = 0
        try:
            with LOCK:
                state = voice_state(voice)
                for chunk in MODEL.generate_audio_stream(state, text, stop=stop):
                    pcm = (np.clip(chunk.numpy().astype(np.float32), -1, 1) * 32767).astype("<i2").tobytes()
                    if not pcm:
                        continue
                    if first is None:
                        first = time.perf_counter() - t0
                    self.wfile.write(b"%x\r\n%s\r\n" % (len(pcm), pcm))
                    self.wfile.flush()
                    sent += len(pcm)
            self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()
            status = "done"
        except (BrokenPipeError, ConnectionResetError):
            stop.set()  # client went away: barge-in
            status = "cancelled"
        audio_s = sent / 2 / MODEL.sample_rate
        took = time.perf_counter() - t0
        print(f"pocket: {status} {audio_s:.2f}s audio in {took:.2f}s (first chunk {first if first is None else round(first, 2)}s, "
              f"RTF {took / audio_s if audio_s else 0:.2f}) voice={voice} text={text[:60]!r}", flush=True)


def main() -> None:
    global ARGS, MODEL, LOAD_SECONDS
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=7395)
    p.add_argument("--model", default="english_18m_refl_2026-10")
    p.add_argument("--voice", default="alba")
    ARGS = p.parse_args()
    t = time.perf_counter()
    MODEL = TTSModel.load_model(language=ARGS.model or None)
    voice_state(ARGS.voice)
    MODEL.generate_audio(VOICES[ARGS.voice], "Ready.")  # warm up
    LOAD_SECONDS = time.perf_counter() - t
    srv = ThreadingHTTPServer(("127.0.0.1", ARGS.port), Handler)
    print(f"pocket bridge ready on 127.0.0.1:{ARGS.port} ({ARGS.model}/{ARGS.voice}, {MODEL.sample_rate} Hz, "
          f"loaded in {LOAD_SECONDS:.1f}s)", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
