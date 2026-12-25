#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.10"
# dependencies = ["httpx>=0.27", "pyyaml>=6"]
# ///
"""Live check: exercise clavem against the real providers.

Three modes:

  live_check.py                     start a throwaway gateway and check it
  live_check.py --write-config DIR  write a config plus key files, then exit
  live_check.py --url URL           check a gateway you started yourself

Credentials come from tests/live-keys.yml, which is gitignored; see
tests/live-keys.example.yml for the shape. Every request goes to the
gateway, never straight to a provider, and the client sends a placeholder
credential so a 200 proves clavem substituted the real key.

What it asserts is clavem's behaviour, not the providers' model
catalogues: an upstream 4xx that is not 401/403 still counts as a pass,
because it proves the request was routed and authenticated. Real,
billable API calls.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path

import httpx
import yaml

REPO = Path(__file__).resolve().parent.parent
DEFAULT_KEYS = REPO / "tests" / "live-keys.yml"
EXAMPLE_KEYS = REPO / "tests" / "live-keys.example.yml"

DEFAULT_MODELS = {
    "anthropic": "claude-haiku-4-5",
    "xai": "grok-3-mini",
    "typesafe": "jev-1.16.0",
}
# Kinds whose JSON answer carries `usage.input_tokens` and `output_tokens`.
MESSAGES_SHAPED = ("anthropic", "typesafe")
PROBE_TEXT = "say hi in 3 words"
PROBE = [{"role": "user", "content": PROBE_TEXT}]

# (input, output, cache_read, credits) as clavem should record them.
Usage = tuple[int, int, int, int]


@dataclass
class Target:
    """One clavem provider instance plus the probe request to send at it."""

    name: str
    kind: str
    base_url: str
    key: str
    path: str
    body: dict
    metered: bool
    client_headers: dict = field(default_factory=dict)
    # Set where the provider also serves the Responses API.
    responses_path: str = ""
    responses_body: dict = field(default_factory=dict)


def build_targets(
    keys: dict, models: dict[str, str], require_keys: bool
) -> tuple[list[Target], list[str]]:
    """Turns the credentials file into targets, reporting what it skipped.

    With require_keys false the api keys are optional: a gateway started
    elsewhere already holds them, and we only need names and paths.
    """
    targets, skipped = [], []

    def section(name: str) -> dict | None:
        entry = keys.get(name)
        if not isinstance(entry, dict):
            if entry is not None:
                skipped.append(f"{name}: expected a mapping in the keys file")
            return None
        if not entry.get("key") and require_keys:
            skipped.append(f"{name}: no key in the keys file")
            return None
        return entry

    def model_for(name: str, entry: dict) -> str:
        return models.get(name) or entry.get("model") or DEFAULT_MODELS[name]

    if (entry := section("anthropic")) is not None:
        targets.append(
            Target(
                name="anthropic",
                kind="anthropic",
                base_url="https://api.anthropic.com",
                key=entry.get("key", ""),
                path="/v1/messages",
                body={
                    "model": model_for("anthropic", entry),
                    "max_tokens": 16,
                    "messages": PROBE,
                },
                metered=True,
                # A native SDK would send its own key here; clavem must
                # replace it rather than pass it upstream.
                client_headers={"x-api-key": "placeholder"},
            )
        )

    if (entry := section("xai")) is not None:
        targets.append(
            Target(
                name="xai",
                kind="xai",
                base_url="https://api.x.ai",
                key=entry.get("key", ""),
                path="/v1/chat/completions",
                body={"model": model_for("xai", entry), "max_tokens": 16, "messages": PROBE},
                metered=True,
                client_headers={"authorization": "Bearer placeholder"},
                responses_path="/v1/responses",
                responses_body={
                    "model": model_for("xai", entry),
                    "max_output_tokens": 16,
                    "input": PROBE_TEXT,
                },
            )
        )

    # The endpoint, deployment and api version are not secrets, but they are
    # the only way to build a valid Azure path, so they are always needed.
    if (entry := section("azure")) is not None:
        missing = [f for f in ("endpoint", "api_version", "deployment") if not entry.get(f)]
        if missing:
            skipped.append(f"azure: keys file is missing {', '.join(missing)}")
        else:
            targets.append(
                Target(
                    name="azure",
                    kind="azure",
                    base_url=entry["endpoint"].rstrip("/"),
                    key=entry.get("key", ""),
                    path=(
                        f"/openai/deployments/{entry['deployment']}/chat/completions"
                        f"?api-version={entry['api_version']}"
                    ),
                    body={
                        # Newer Azure deployments reject max_tokens.
                        "max_completion_tokens": 16,
                        "messages": PROBE,
                    },
                    metered=True,
                    client_headers={"api-key": "placeholder"},
                    responses_path="/openai/v1/responses",
                    responses_body={
                        "model": entry["deployment"],
                        # Room to finish: a reasoning deployment cut short
                        # reports no output tokens at all.
                        "max_output_tokens": 512,
                        "input": PROBE_TEXT,
                    },
                )
            )

    if (entry := section("typesafe")) is not None:
        targets.append(
            Target(
                name="typesafe",
                kind="typesafe",
                base_url="https://api.typesafe.ai",
                key=entry.get("key", ""),
                path="/v1/systemone",
                body={
                    "model": model_for("typesafe", entry),
                    "state": {"message": PROBE_TEXT},
                    "questions": {
                        "q": {"type": "noul", "instructions": "Is this message a greeting request?"}
                    },
                },
                metered=True,
                client_headers={"authorization": "Bearer placeholder"},
            )
        )

    # One search, one credit. The request does not ask for usage, so a
    # recorded credit shows the gateway asked for it.
    if (entry := section("tavily")) is not None:
        targets.append(
            Target(
                name="tavily",
                kind="tavily",
                base_url="https://api.tavily.com",
                key=entry.get("key", ""),
                path="/search",
                body={"query": "what is an api gateway", "max_results": 1},
                metered=True,
                client_headers={"authorization": "Bearer placeholder"},
            )
        )

    # Any other section is an OpenAI-compatible service under its own name.
    for name, entry in keys.items():
        if name in ("anthropic", "xai", "azure", "typesafe", "tavily"):
            continue
        if not isinstance(entry, dict) or entry.get("kind") != "openai":
            skipped.append(f"{name}: no adapter for this kind yet")
            continue
        missing = [f for f in ("base_url", "model") if not entry.get(f)]
        if missing or (entry := section(name)) is None:
            if missing:
                skipped.append(f"{name}: keys file is missing {', '.join(missing)}")
            continue
        model = models.get(name) or entry["model"]
        targets.append(
            Target(
                name=name,
                kind="openai",
                base_url=entry["base_url"].rstrip("/"),
                key=entry.get("key", ""),
                path="/v1/chat/completions",
                # Room for a model that reasons before it answers.
                body={"model": model, "max_completion_tokens": 64, "messages": PROBE},
                metered=True,
                client_headers={"authorization": "Bearer placeholder"},
                responses_path="/v1/responses",
                responses_body={"model": model, "max_output_tokens": 512, "input": PROBE_TEXT},
            )
        )

    return targets, skipped


def write_config(dirpath: Path, targets: list[Target], port: int, force: bool) -> Path:
    config = dirpath / "clavem.toml"
    key_files = {t.name: dirpath / f"{t.name}.key" for t in targets}
    clashes = [p for p in [config, *key_files.values()] if p.exists()]
    if clashes and not force:
        sys.exit(
            "refusing to overwrite: "
            + ", ".join(str(p) for p in clashes)
            + "\npass --force if that is what you want"
        )

    lines = ["[server]", f'listen = "127.0.0.1:{port}"', ""]
    for t in targets:
        write_secret(key_files[t.name], t.key)
        lines += [
            "[[provider]]",
            f'name = "{t.name}"',
            f'kind = "{t.kind}"',
            f'base_url = "{t.base_url}"',
            f'key_file = "{key_files[t.name].as_posix()}"',
            "",
        ]
    config.write_text("\n".join(lines), encoding="utf-8")
    return config


def write_secret(path: Path, value: str) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(value.strip() + "\n")


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def find_binary(explicit: str | None) -> Path:
    if explicit:
        return Path(explicit)
    exe = "clavem.exe" if os.name == "nt" else "clavem"
    for profile in ("release", "debug"):
        candidate = REPO / "target" / profile / exe
        if candidate.exists():
            return candidate
    sys.exit("no clavem binary found; run cargo build or pass --binary")


def wait_ready(base: str, proc: subprocess.Popen | None, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"gateway exited early with code {proc.returncode}")
        try:
            # Any response proves the listener is up; / is an unknown prefix.
            httpx.get(f"{base}/", timeout=2.0)
            return
        except httpx.HTTPError:
            time.sleep(0.2)
    raise RuntimeError(f"nothing answering on {base}")


class Results:
    def __init__(self) -> None:
        self.rows: list[tuple[str, str, str]] = []
        # Per provider, in request order: what each metered request should
        # have been recorded as. None where the client was not shown usage.
        self.expected: dict[str, list[tuple[str, Usage | None]]] = {}

    def expect(self, provider: str, label: str, usage: Usage | None) -> None:
        self.expected.setdefault(provider, []).append((label, usage))

    def add(self, status: str, name: str, detail: str = "") -> None:
        self.rows.append((status, name, detail))
        print(f"{status:<4} {name}{' - ' + detail if detail else ''}", flush=True)

    def failed(self) -> int:
        return sum(1 for status, _, _ in self.rows if status == "FAIL")


def check_unknown_provider(base: str, r: Results) -> None:
    resp = httpx.post(f"{base}/no-such-provider/v1/chat/completions", json={}, timeout=10.0)
    if resp.status_code != 404:
        r.add("FAIL", "unknown prefix rejected", f"got {resp.status_code}")
        return
    kind = resp.json().get("error", {}).get("type")
    if kind != "unknown_provider":
        r.add("FAIL", "unknown prefix rejected", f"error.type={kind}")
        return
    r.add("PASS", "unknown prefix rejected", "404 unknown_provider")


def check_forward(base: str, t: Target, r: Results) -> bool:
    """Returns True if the upstream answered 200."""
    url = f"{base}/{t.name}{t.path}"
    headers = {"content-type": "application/json", **t.client_headers}
    try:
        resp = httpx.post(url, json=t.body, headers=headers, timeout=90.0)
    except httpx.HTTPError as e:
        r.add("FAIL", f"{t.name} forward", f"{type(e).__name__}: {e}")
        return False

    if resp.status_code == 404 and error_type(resp) == "unknown_provider":
        r.add("FAIL", f"{t.name} forward", f"gateway has no provider named {t.name!r}")
        return False
    if resp.status_code in (401, 403):
        r.add("FAIL", f"{t.name} forward", f"upstream rejected the credential ({resp.status_code})")
        return False
    if resp.status_code >= 500:
        r.add("FAIL", f"{t.name} forward", f"{resp.status_code} {resp.text[:200]}")
        return False
    if resp.status_code != 200:
        # Routed and authenticated, but the upstream did not like the request
        # itself (usually an unknown model id for this account).
        r.add("PASS", f"{t.name} forward", f"routed, upstream {resp.status_code}: {upstream_msg(resp)}")
        return False

    r.add("PASS", f"{t.name} forward", f"200, {summarize(resp)}")
    dialect = "anthropic" if t.kind in MESSAGES_SHAPED else "credits" if t.kind == "tavily" else "chat"
    r.expect(t.name, "forward", body_usage(resp, dialect))
    return True


def expected_usage(u: dict, dialect: str) -> Usage:
    """What clavem should record for a usage object the client received."""
    if dialect == "credits":
        return (0, 0, 0, u.get("credits", 0))
    if dialect == "anthropic":
        return (
            u.get("input_tokens", 0),
            u.get("output_tokens", 0),
            u.get("cache_read_input_tokens") or 0,
            0,
        )
    if dialect == "chat":
        prompt = u.get("prompt_tokens", 0)
        cached = min((u.get("prompt_tokens_details") or {}).get("cached_tokens") or 0, prompt)
        # Some providers count reasoning tokens outside completion_tokens.
        out = max(u.get("completion_tokens", 0), u.get("total_tokens", 0) - prompt)
        return (prompt - cached, out, cached, 0)
    inp = u.get("input_tokens", 0)
    cached = min((u.get("input_tokens_details") or {}).get("cached_tokens") or 0, inp)
    return (inp - cached, u.get("output_tokens", 0), cached, 0)


def body_usage(resp: httpx.Response, dialect: str) -> Usage | None:
    try:
        usage = resp.json().get("usage")
    except ValueError:
        return None
    return expected_usage(usage, dialect) if isinstance(usage, dict) else None


def error_type(resp: httpx.Response) -> str:
    try:
        return resp.json().get("error", {}).get("type", "")
    except ValueError:
        return ""


def upstream_msg(resp: httpx.Response) -> str:
    try:
        body = resp.json()
    except ValueError:
        return resp.text[:120]
    err = body.get("error", body)
    if isinstance(err, dict):
        return str(err.get("message", err))[:160]
    return str(err)[:160]


def summarize(resp: httpx.Response) -> str:
    try:
        body = resp.json()
    except ValueError:
        return f"{len(resp.content)} bytes"
    usage = body.get("usage", {})
    model = body.get("model", "?")
    if "input_tokens" in usage:
        return f"model={model} in={usage['input_tokens']} out={usage['output_tokens']}"
    if "credits" in usage:
        return f"credits={usage['credits']}"
    if "prompt_tokens" in usage:
        return f"model={model} prompt={usage['prompt_tokens']} completion={usage.get('completion_tokens')}"
    return f"model={model}"


def check_stream(base: str, t: Target, r: Results) -> None:
    body = dict(t.body, stream=True)
    headers = {"content-type": "application/json", **t.client_headers}
    try:
        with httpx.stream(
            "POST", f"{base}/{t.name}{t.path}", json=body, headers=headers, timeout=90.0
        ) as resp:
            if resp.status_code != 200:
                resp.read()
                r.add("PASS", f"{t.name} stream", f"routed, upstream {resp.status_code}")
                return
            events = list(sse_events(resp))
    except httpx.HTTPError as e:
        r.add("FAIL", f"{t.name} stream", f"{type(e).__name__}: {e}")
        return

    names = [name for name, _ in events]
    if "message_stop" not in names and "message_delta" not in names:
        r.add("FAIL", f"{t.name} stream", f"unexpected events: {names[:5]}")
        return
    usage: dict = {}
    for name, data in events:
        if name == "message_start":
            usage.update(data.get("message", {}).get("usage") or {})
        elif name == "message_delta":
            usage.update(data.get("usage") or {})
    r.add("PASS", f"{t.name} stream", f"{len(events)} sse events")
    r.expect(t.name, "stream", expected_usage(usage, "anthropic"))


def sse_events(resp: httpx.Response):
    """Yields (event name, parsed data) per SSE event; data is the raw
    string where it is not JSON, as with the [DONE] marker."""
    name, data = "", None
    for line in resp.iter_lines():
        if line.startswith("event:"):
            name = line[6:].strip()
        elif line.startswith("data:"):
            raw = line[5:].strip()
            try:
                data = json.loads(raw)
            except ValueError:
                data = raw
        elif not line and data is not None:
            yield name, data
            name, data = "", None
    if data is not None:
        yield name, data


def check_chat_stream(base: str, t: Target, r: Results, ask_usage: bool) -> None:
    """A Chat Completions stream. Without `include_usage` the client must not
    be sent the usage chunk the gateway asked for on its own account."""
    label = "stream with usage" if ask_usage else "stream"
    body = dict(t.body, stream=True)
    if ask_usage:
        body["stream_options"] = {"include_usage": True}
    headers = {"content-type": "application/json", **t.client_headers}
    try:
        with httpx.stream(
            "POST", f"{base}/{t.name}{t.path}", json=body, headers=headers, timeout=90.0
        ) as resp:
            if resp.status_code != 200:
                resp.read()
                r.add("PASS", f"{t.name} {label}", f"routed, upstream {resp.status_code}: {upstream_msg(resp)}")
                return
            events = [data for _, data in sse_events(resp)]
    except httpx.HTTPError as e:
        r.add("FAIL", f"{t.name} {label}", f"{type(e).__name__}: {e}")
        return

    chunks = [e for e in events if isinstance(e, dict)]
    usage_only = [c for c in chunks if not c.get("choices") and isinstance(c.get("usage"), dict)]
    with_usage = [c["usage"] for c in chunks if isinstance(c.get("usage"), dict)]
    if "[DONE]" not in events:
        r.add("FAIL", f"{t.name} {label}", f"no [DONE] after {len(chunks)} chunks")
    elif not ask_usage and usage_only:
        r.add("FAIL", f"{t.name} {label}", "client received a usage chunk it did not ask for")
    elif ask_usage and not with_usage:
        r.add("FAIL", f"{t.name} {label}", "client asked for usage and received none")
    else:
        r.add("PASS", f"{t.name} {label}", f"{len(chunks)} chunks, {len(with_usage)} with usage")
    r.expect(t.name, label, expected_usage(with_usage[-1], "chat") if with_usage else None)


RESPONSE_END = ("response.completed", "response.incomplete", "response.failed")


def check_responses(base: str, t: Target, r: Results, stream: bool) -> None:
    label = "responses stream" if stream else "responses"
    body = dict(t.responses_body, stream=True) if stream else t.responses_body
    headers = {"content-type": "application/json", **t.client_headers}
    url = f"{base}/{t.name}{t.responses_path}"
    try:
        if not stream:
            resp = httpx.post(url, json=body, headers=headers, timeout=90.0)
            if resp.status_code != 200:
                r.add("PASS", f"{t.name} {label}", f"routed, upstream {resp.status_code}: {upstream_msg(resp)}")
                return
            usage = body_usage(resp, "responses")
            r.add("PASS" if usage else "FAIL", f"{t.name} {label}", f"200, usage {usage}")
            r.expect(t.name, label, usage)
            return
        with httpx.stream("POST", url, json=body, headers=headers, timeout=90.0) as resp:
            if resp.status_code != 200:
                resp.read()
                r.add("PASS", f"{t.name} {label}", f"routed, upstream {resp.status_code}: {upstream_msg(resp)}")
                return
            events = list(sse_events(resp))
    except httpx.HTTPError as e:
        r.add("FAIL", f"{t.name} {label}", f"{type(e).__name__}: {e}")
        return

    last = next(
        (d for _, d in reversed(events) if isinstance(d, dict) and d.get("type") in RESPONSE_END),
        None,
    )
    usage = (last or {}).get("response", {}).get("usage")
    if last is None:
        r.add("FAIL", f"{t.name} {label}", f"no final event in {len(events)} events")
        return
    r.add("PASS", f"{t.name} {label}", f"{len(events)} sse events, ended {last['type']}")
    r.expect(t.name, label, expected_usage(usage, "responses") if isinstance(usage, dict) else None)


ANSI = re.compile(r"\x1b\[[0-9;]*m")
METER_LINE = re.compile(
    r"\[(?P<provider>[A-Za-z0-9_-]+)/(?P<model>[^\]\s]+)\] in=(?P<in>\d+) out=(?P<out>\d+)"
    r" cache_create=\d+ cache_read=(?P<cache_read>\d+)(?: credits=(?P<credits>\d+))?"
    r"(?P<partial> partial)? \|"
)


def check_metering(log: str | None, targets: list[Target], r: Results) -> None:
    """Every metered request must appear in the gateway log, in order, as a
    complete record equal to the usage the client was shown."""
    if log is None:
        for t in targets:
            r.add("SKIP", f"{t.name} metering", "no gateway log to read; pass --log")
        return

    metered: dict[str, list[tuple[str, Usage, bool]]] = {}
    for m in METER_LINE.finditer(ANSI.sub("", log)):
        metered.setdefault(m.group("provider"), []).append((
            m.group("model"),
            (
                int(m.group("in")),
                int(m.group("out")),
                int(m.group("cache_read")),
                int(m.group("credits") or 0),
            ),
            m.group("partial") is not None,
        ))

    for t in targets:
        expected = r.expected.get(t.name, [])
        if not expected:
            r.add("SKIP", f"{t.name} metering", "no successful upstream call to meter")
            continue
        seen = metered.get(t.name, [])
        if not t.metered:
            if seen:
                r.add("FAIL", f"{t.name} metering", f"metered but this kind has no sniffer: {seen}")
            else:
                r.add("PASS", f"{t.name} metering", "not metered, as expected")
            continue
        if len(seen) < len(expected):
            r.add("FAIL", f"{t.name} metering", f"{len(seen)} recorded for {len(expected)} requests")
            continue
        # An attached gateway's log may hold earlier runs; ours are the last.
        for (label, want), (model, got, partial) in zip(expected, seen[-len(expected):]):
            name = f"{t.name} metering: {label}"
            detail = f"{model} in={got[0]} out={got[1]} cache_read={got[2]}"
            if got[3]:
                detail = f"{model} credits={got[3]}"
            if partial:
                r.add("FAIL", name, f"{detail}, recorded as partial")
            elif want is None and (got[0] > 0 or got[3] > 0):
                r.add("PASS", name, f"{detail} (usage not shown to the client)")
            elif want is None:
                r.add("FAIL", name, f"{detail}, nothing recorded")
            elif want == got:
                r.add("PASS", name, detail)
            else:
                r.add("FAIL", name, f"{detail}, client saw {want}")


def run_checks(base: str, targets: list[Target], r: Results) -> None:
    check_unknown_provider(base, r)
    for t in targets:
        if not check_forward(base, t, r):
            continue
        if t.kind == "anthropic":
            check_stream(base, t, r)
        elif t.kind not in ("typesafe", "tavily"):
            check_chat_stream(base, t, r, ask_usage=False)
            check_chat_stream(base, t, r, ask_usage=True)
        if t.responses_path:
            check_responses(base, t, r, stream=False)
            check_responses(base, t, r, stream=True)


def main() -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--keys", type=Path, default=DEFAULT_KEYS, help="credentials yaml")
    ap.add_argument("--url", help="check a gateway already running at this url")
    ap.add_argument("--log", type=Path, help="gateway log file, for the metering checks")
    ap.add_argument(
        "--write-config",
        type=Path,
        metavar="DIR",
        help="write a config and key files into DIR, then exit",
    )
    ap.add_argument("--force", action="store_true", help="overwrite existing config or key files")
    ap.add_argument("--port", type=int, default=4567, help="listen port for --write-config")
    ap.add_argument("--binary", help="clavem binary (default: target/release then target/debug)")
    ap.add_argument("--only", help="comma-separated provider names to check")
    ap.add_argument("--anthropic-model", help="override the model id from the keys file")
    ap.add_argument("--xai-model", help="override the model id from the keys file")
    args = ap.parse_args()

    if not args.keys.exists():
        sys.exit(
            f"no credentials file at {args.keys}\n"
            f"copy {EXAMPLE_KEYS.name} to {args.keys.name} and fill it in"
        )
    keys = yaml.safe_load(args.keys.read_text(encoding="utf-8")) or {}

    attached = bool(args.url)
    models = {"anthropic": args.anthropic_model, "xai": args.xai_model}
    targets, skipped = build_targets(keys, models, require_keys=not attached)
    if args.only:
        wanted = {n.strip() for n in args.only.split(",")}
        targets = [t for t in targets if t.name in wanted]
    if not targets:
        sys.exit("no usable providers in the credentials file")

    if args.write_config:
        args.write_config.mkdir(parents=True, exist_ok=True)
        config = write_config(args.write_config, targets, args.port, args.force)
        names = ", ".join(t.name for t in targets)
        print(f"wrote {config} with providers: {names}")
        print("\nstart the gateway:")
        print(f"  cargo run -- --config {config}")
        print("\nthen check it:")
        print(f"  uv run tests/live_check.py --url http://127.0.0.1:{args.port}")
        return 0

    r = Results()
    for note in skipped:
        r.add("SKIP", note)

    if attached:
        base = args.url.rstrip("/")
        log = None
        try:
            wait_ready(base, None, timeout=5.0)
            print(f"checking gateway at {base}, providers: "
                  f"{', '.join(t.name for t in targets)}\n", flush=True)
            run_checks(base, targets, r)
            if args.log:
                log = args.log.read_text(encoding="utf-8", errors="replace")
            check_metering(log, targets, r)
        except Exception as e:  # noqa: BLE001 - report and fail, never mask
            r.add("FAIL", "harness", f"{type(e).__name__}: {e}")
        failed = r.failed()
        print(f"\n{len(r.rows)} checks, {failed} failed")
        return 1 if failed else 0

    binary = find_binary(args.binary)
    port = free_port()
    base = f"http://127.0.0.1:{port}"
    workdir = Path(tempfile.mkdtemp(prefix="clavem-live-"))
    log: str | None = None
    try:
        config = write_config(workdir, targets, port, force=True)
        logfile = workdir / "clavem.log"
        with open(logfile, "w", encoding="utf-8") as sink:
            proc = subprocess.Popen(
                [str(binary), "--config", str(config)],
                stdout=sink,
                stderr=subprocess.STDOUT,
            )
            try:
                wait_ready(base, proc, timeout=20.0)
                print(f"gateway {binary.name} on {base}, providers: "
                      f"{', '.join(t.name for t in targets)}\n", flush=True)
                run_checks(base, targets, r)
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()

        log = logfile.read_text(encoding="utf-8", errors="replace")
        check_metering(log, targets, r)
    except Exception as e:  # noqa: BLE001 - report and fail, never mask
        r.add("FAIL", "harness", f"{type(e).__name__}: {e}")
    finally:
        # The temp dir holds real credentials, so always remove it.
        shutil.rmtree(workdir, ignore_errors=True)

    failed = r.failed()
    print(f"\n{len(r.rows)} checks, {failed} failed")
    if failed and log:
        print("\n--- gateway log ---")
        print(log.strip())
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
