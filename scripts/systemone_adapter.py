#!/usr/bin/env python3
"""System One adapter for RisingWave's ai_decide() AND StarRocks 4.2 AI providers.

ai_decide(state, model_url, model, questions, api_key) POSTs
{"state", "model", "questions"} to model_url and expects
{"answers": {...}} with strictly typed answers (noul/choice/score).
StarRocks 4.2's ai_* functions instead speak the OPENAI chat protocol to
a CREATE AI PROVIDER endpoint — this adapter serves BOTH: /v1/systemone
(the RW contract) and /v1/chat/completions (OpenAI shape for SR), both
bridged to the same Anthropic-style LLM gateway.

The real gateway token never enters RisingWave: demo SQL passes a dummy
api_key (Bearer) which this adapter ignores. Run with the token in env:

    set -a; . .env 2>/dev/null; set +a   # or export ANTHROPIC_*
    PORT=8011 uv run python scripts/systemone_adapter.py

model_url for ai_decide is then http://host.docker.internal:8011/v1/systemone
(RW containers reach the host via host.docker.internal).
"""

import json
import os
import re
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("PORT", "8011"))
GATEWAY = os.environ.get("ANTHROPIC_BASE_URL", "").rstrip("/")
TOKEN = os.environ.get("ANTHROPIC_AUTH_TOKEN", "")
DEFAULT_MODEL = os.environ.get("ANTHROPIC_MODEL", "glm-5.3-flash")

SYSTEM_PROMPT = """You are a decision engine. Answer the given questions about the given state.
Reply with ONLY a JSON object of this exact shape (no prose, no code fences):
{"answers": {"<question name>": {"type": "<question type>", ...fields...}, ...}}
Field rules per question type:
- "noul":   {"type":"noul","probability": <number in [0,1]>}
- "choice": {"type":"choice","choice":"<one of the option labels>",
             "confidence": <number in [0,1]>,
             "probabilities": {"<label>": <number in [0,1]>, ...}}  # must include every option label
- "score":  {"type":"score","score": <fractional position 0..levels-1>,
             "confidence": <number in [0,1]>,
             "probabilities": [<one number per level, same order, in [0,1]>]}
If the state does not contain enough information to answer a question, use
{"type":"refusal"} for that question instead of guessing."""


def _build_user_prompt(state, questions):
    return (
        f"STATE (JSON):\n{json.dumps(state)}\n\n"
        f"QUESTIONS (JSON):\n{json.dumps(questions)}\n\n"
        "Return the answers JSON now."
    )


def _extract_json(text):
    """Pull the first JSON object out of a model reply (tolerates fences)."""
    m = re.search(r"\{.*\}", text, re.DOTALL)
    if not m:
        return None
    try:
        return json.loads(m.group(0))
    except json.JSONDecodeError:
        return None


def _gateway_text(system, user_content, model, max_tokens=1024, attempts=2):
    """Call the Anthropic-style gateway; return the raw reply text or None.
    Shared by the /v1/systemone contract (RW) and the OpenAI-compatible
    /v1/chat/completions route (StarRocks 4.2 AI providers, 2026-12-25)."""
    body = json.dumps({
        "model": model or DEFAULT_MODEL,
        "max_tokens": max_tokens,
        "system": system or SYSTEM_PROMPT,
        "messages": [{"role": "user", "content": user_content}],
    }).encode()
    req = urllib.request.Request(
        f"{GATEWAY}/v1/messages", body,
        {"content-type": "application/json",
         "anthropic-version": "2023-06-01",
         "x-api-key": TOKEN},
    )
    for _ in range(attempts):
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                reply = json.load(resp)
            text = "".join(b.get("text", "") for b in reply.get("content", []))
            if text.strip():
                return text
        except Exception:
            time.sleep(1)
    return None


def _ask_gateway(state, model, questions, attempts=2):
    """Call the Anthropic-style gateway; return the answers dict or None."""
    text = _gateway_text(SYSTEM_PROMPT, _build_user_prompt(state, questions),
                         model, attempts=attempts)
    if text is None:
        return None
    parsed = _extract_json(text)
    if isinstance(parsed, dict) and isinstance(parsed.get("answers"), dict):
        return parsed["answers"]
    return None


class Handler(BaseHTTPRequestHandler):
    def _send(self, code, body, ctype="application/json"):
        self.send_response(code)
        self.send_header("content-type", ctype)
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        # Health/usage info; never includes the token.
        self._send(200, json.dumps({
            "service": "systemone-adapter",
            "gateway": GATEWAY or "(ANTHROPIC_BASE_URL not set)",
            "token_configured": bool(TOKEN),
            "default_model": DEFAULT_MODEL,
        }).encode())

    def do_POST(self):
        if self.path == "/v1/chat/completions":
            # OPENAI-COMPATIBLE route for StarRocks 4.2 AI providers: SR's
            # ai_* functions speak the OpenAI chat protocol to the provider
            # endpoint, so this route translates {model, messages} into the
            # gateway's Anthropic-style call and answers in OpenAI shape.
            # The gateway token never leaves this process; demo SQL passes
            # a dummy api_key which is ignored here exactly as /v1/systemone does.
            try:
                length = int(self.headers.get("content-length", 0))
                payload = json.loads(self.rfile.read(length))
            except Exception:
                return self._send(400, b'{"error":"bad json"}')
            messages = payload.get("messages") or []
            system = "\n".join(m.get("content", "") for m in messages
                               if m.get("role") == "system")
            user = "\n".join(m.get("content", "") for m in messages
                             if m.get("role") != "system")
            if not user.strip():
                return self._send(400, b'{"error":"messages with a user turn required"}')
            text = _gateway_text(system or None, user,
                                 payload.get("model"),
                                 max_tokens=int(payload.get("max_tokens") or 1024))
            if text is None:
                return self._send(502, b'{"error":"gateway did not return usable text"}')
            self._send(200, json.dumps({
                "id": "chatcmpl-systemone-adapter",
                "object": "chat.completion",
                "created": int(time.time()),
                "model": payload.get("model") or DEFAULT_MODEL,
                "choices": [{"index": 0,
                             "message": {"role": "assistant", "content": text},
                             "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 0, "completion_tokens": 0,
                          "total_tokens": 0},
            }).encode())
            return
        if self.path != "/v1/systemone":
            return self._send(404, b'{"error":"not found"}')
        try:
            length = int(self.headers.get("content-length", 0))
            payload = json.loads(self.rfile.read(length))
        except Exception:
            return self._send(400, b'{"error":"bad json"}')
        state = payload.get("state")
        model = payload.get("model") or DEFAULT_MODEL
        questions = payload.get("questions") or {}
        if state is None or not questions:
            return self._send(400, b'{"error":"state and questions required"}')
        answers = _ask_gateway(state, model, questions)
        if answers is None:
            return self._send(502, b'{"error":"gateway did not return usable answers"}')
        self._send(200, json.dumps({"answers": answers}).encode())

    def log_message(self, fmt, *args):  # keep the token out of any logging
        pass


if __name__ == "__main__":
    if not GATEWAY or not TOKEN:
        raise SystemExit(
            "ANTHROPIC_BASE_URL / ANTHROPIC_AUTH_TOKEN must be in the environment"
        )
    print(f"systemone-adapter on :{PORT} -> {GATEWAY} (model: {DEFAULT_MODEL})", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
