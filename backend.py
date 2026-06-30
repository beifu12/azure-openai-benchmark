"""
Azure OpenAI Benchmark Web Panel — single-file FastAPI backend.

Start:
  source .venv/bin/activate
  uvicorn backend:app --host 0.0.0.0 --port 8080

Optional Basic Auth (env vars):
  BENCH_AUTH=on
  BENCH_AUTH_USER=admin
  BENCH_AUTH_PASS=changeme
"""

import asyncio
import json
import logging
import os
import signal
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("bench-panel")

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

PORT = int(os.getenv("BENCH_PORT", "8080"))
BENCH_AUTH = os.getenv("BENCH_AUTH", "").lower() == "on"
BENCH_AUTH_USER = os.getenv("BENCH_AUTH_USER", "admin")
BENCH_AUTH_PASS = os.getenv("BENCH_AUTH_PASS", "changeme")

BENCHMARK_DIR = Path(__file__).resolve().parent
VENV_PYTHON = str(BENCHMARK_DIR / ".venv" / "bin" / "python")


# ---------------------------------------------------------------------------
# Global state
# ---------------------------------------------------------------------------

class BenchState:
    """Holds all mutable runtime state for the benchmark runner."""

    def __init__(self):
        self.process: Optional[asyncio.subprocess.Process] = None
        self.running = False
        self.loop_mode = False
        self.config: dict = {}
        self.latest_metrics: dict = {}
        self.metrics_queues: list[asyncio.Queue] = []
        self._q_lock = asyncio.Lock()
        self.run_count = 0
        self.stopping = False  # True when user requested stop (don't restart)
        # Scheduling
        self.stored_key: str = ""          # API key for schedules (never persisted)
        self.schedules: list[dict] = []     # list of schedule dicts
        self._schedules_lock = asyncio.Lock()
        self.scheduler_task: Optional[asyncio.Task] = None

    async def broadcast(self, data: dict):
        async with self._q_lock:
            for q in self.metrics_queues:
                try:
                    q.put_nowait(data)
                except asyncio.QueueFull:
                    pass  # drop for slow clients

    async def add_queue(self, q: asyncio.Queue):
        async with self._q_lock:
            self.metrics_queues.append(q)

    async def remove_queue(self, q: asyncio.Queue):
        async with self._q_lock:
            try:
                self.metrics_queues.remove(q)
            except ValueError:
                pass

    def reset_metrics(self):
        self.latest_metrics = {}


state = BenchState()

SCHEDULES_FILE = BENCHMARK_DIR / "schedules.json"
AUDIT_LOG_FILE = BENCHMARK_DIR / "audit_log.jsonl"


# ---------------------------------------------------------------------------
# Schedule persistence (API key NEVER written to this file)
# ---------------------------------------------------------------------------

def load_schedules():
    """Load schedules from disk. Returns list, empty if file missing/corrupt."""
    try:
        if SCHEDULES_FILE.exists():
            data = json.loads(SCHEDULES_FILE.read_text())
            logger.info("Loaded %d schedule(s) from %s", len(data), SCHEDULES_FILE)
            return data
    except Exception as exc:
        logger.warning("Failed to load schedules: %s", exc)
    return []


def save_schedules():
    """Persist schedules to disk. API key is NEVER in schedule dicts."""
    try:
        SCHEDULES_FILE.write_text(json.dumps(state.schedules, indent=2, default=str))
    except Exception as exc:
        logger.error("Failed to save schedules: %s", exc)


def _append_audit_log(entry: dict):
    """Append a single audit entry as a JSON line to the audit log file."""
    try:
        with open(AUDIT_LOG_FILE, "a") as f:
            f.write(json.dumps(entry, default=str) + "\n")
        logger.info("Audit log appended for schedule '%s'", entry.get("schedule_name", entry.get("schedule_id")))
    except Exception as exc:
        logger.error("Failed to write audit log: %s", exc)


def _read_audit_log(schedule_id: str = None, limit: int = 100) -> list[dict]:
    """Read audit log entries, optionally filtered by schedule_id. Returns newest first."""
    entries = []
    try:
        if AUDIT_LOG_FILE.exists():
            with open(AUDIT_LOG_FILE, "r") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        e = json.loads(line)
                        if schedule_id is None or e.get("schedule_id") == schedule_id:
                            entries.append(e)
                    except json.JSONDecodeError:
                        continue
    except Exception as exc:
        logger.error("Failed to read audit log: %s", exc)
    # Newest first
    entries.reverse()
    if limit and limit > 0:
        entries = entries[:limit]
    return entries


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# --- 安全常量 ---
MAX_CLIENTS = 500
MIN_RATE = 60

def _auto_clients(rate: int) -> int:
    """Calculate sensible concurrent clients based on target RPM.

    Assumes ~0.5s E2E latency per request. Minimum 20, and a ceiling of 500
    to avoid overwhelming the local machine.
    """
    # clients = max(20, rate / 60 * 0.5)  — for 0.5s latency
    # Simplified: clients = rate / 100, clamped [20, 500]
    return max(20, min(MAX_CLIENTS, max(20, int(rate / 100))))


def _fmt_time(ts: str | None) -> str:
    """Format ISO timestamp for display, or '—' if None."""
    if not ts:
        return "—"
    try:
        dt = datetime.fromisoformat(ts)
        return dt.strftime("%H:%M:%S")
    except Exception:
        return ts


# ---------------------------------------------------------------------------
# Scheduler background loop
# ---------------------------------------------------------------------------

async def _scheduler_loop():
    """Wake every 10s, check for due schedules, start if idle."""
    logger.info("Scheduler loop started")
    while True:
        await asyncio.sleep(10)
        if state.stopping:
            continue  # don't interfere with user stop

        async with state._schedules_lock:
            due = [s for s in state.schedules if s.get("enabled") and s.get("next_run")]

        for sched in due:
            try:
                next_dt = datetime.fromisoformat(sched["next_run"])
            except Exception:
                continue
            if datetime.now(timezone.utc) < next_dt:
                continue

            # Schedule is due — try to start.
            if state.running:
                # Busy — reschedule for next interval.
                logger.info("Schedule '%s' due but benchmark busy — skipping", sched.get("name"))
                sched["next_run"] = _calc_next_run(sched)
                save_schedules()
                continue

            if not state.stored_key:
                logger.warning("Schedule '%s' due but no schedule key set — skipping", sched.get("name"))
                sched["next_run"] = _calc_next_run(sched)
                save_schedules()
                continue

            logger.info("Schedule '%s' triggered", sched.get("name"))
            await _run_scheduled(sched)

            # Only run one schedule per tick.
            break


def _calc_next_run(sched: dict) -> str:
    """Calculate next_run based on now + interval_minutes."""
    from datetime import timedelta
    return (datetime.now(timezone.utc) + timedelta(minutes=sched["interval_minutes"])).isoformat()


async def _run_burst_scheduled(sched: dict):
    """Execute a burst-type scheduled run using trigger_429.py."""
    save_schedules()

    concurrency = sched.get("burst_concurrency", 800)
    workers = sched.get("burst_workers", 2)
    duration = sched["duration_seconds"]

    # Safety clamp for burst schedules
    if concurrency > 3000:
        concurrency = 3000
    if workers > 8:
        workers = 8
    if concurrency * workers > 16000:
        workers = max(1, min(workers, 16000 // concurrency))

    state.config = {
        "base_endpoint": sched["base_endpoint"],
        "deployment": sched["deployment"],
        "api_key": state.stored_key,
        "api_version": sched.get("api_version", "2025-01-01-preview"),
        "rate": sched.get("rate", 0),
        "clients": 0,
        "context_tokens": sched.get("context_tokens", 10),
        "max_tokens": sched.get("max_tokens", 2),
        "duration": duration,
        "_schedule_id": sched["id"],
        "_burst": True,
        "_burst_concurrency": concurrency,
        "_burst_workers": workers,
    }
    state.loop_mode = False
    state.stopping = False
    state.run_count = 0
    state.reset_metrics()

    await state.broadcast({
        "event": "schedule_triggered",
        "schedule_id": sched["id"],
        "schedule_name": sched.get("name", ""),
        "type": "burst",
        "workers": workers,
        "concurrency": concurrency,
    })

    # Build and spawn the trigger_429 command
    trigger_script = BENCHMARK_DIR / "trigger_429.py"
    env = os.environ.copy()
    env["TRIGGER_API_KEY"] = state.stored_key

    cmd = [
        VENV_PYTHON, str(trigger_script),
        "--key", state.stored_key,
        "--endpoint", sched["base_endpoint"],
        "--deployment", sched["deployment"],
        "--api-version", sched.get("api_version", "2025-01-01-preview"),
        "-c", str(concurrency),
        "-t", str(duration),
        "-w", str(workers),
        "--context-tokens", str(sched.get("context_tokens", 10)),
        "--max-tokens", str(sched.get("max_tokens", 2)),
    ]

    safe_cmd = " ".join(cmd).replace(state.stored_key, "***")
    logger.info("Burst schedule '%s': workers=%d concurrency=%d duration=%ds cmd=%s",
                sched.get("name"), workers, concurrency, duration, safe_cmd)

    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=env,
    )
    state.process = proc
    state.running = True

    # Shared accumulator for aggregate parsing
    all_stdout_lines = []

    async def read_burst_stdout(proc):
        try:
            while True:
                line = await proc.stdout.readline()
                if not line:
                    break
                text = line.decode(errors="replace").strip()
                if text:
                    all_stdout_lines.append(text)
                    await state.broadcast({"event": "trigger_stdout", "text": text})
                    # Parse per-worker metrics for live display
                    if "rate=" in text and ("200=" in text or "429=" in text):
                        try:
                            parts = text.split()
                            sent_part = [p for p in parts if p.startswith("sent=")]
                            rate_part = [p for p in parts if p.startswith("rate=")]
                            c429_part = [p for p in parts if p.startswith("429=")]
                            if sent_part and rate_part:
                                state.latest_metrics = {
                                    "completed": int(sent_part[0].split("=")[1]),
                                    "rpm": float(rate_part[0].split("=")[1].rstrip("/min")),
                                    "throttled": int(c429_part[0].split("=")[1]) if c429_part else 0,
                                    "failures": 0,
                                }
                                await state.broadcast(state.latest_metrics)
                        except Exception:
                            pass
        except Exception as exc:
            logger.warning("burst stdout error: %s", exc)

    async def wait_burst(proc):
        await proc.wait()
        state.process = None
        state.running = False

        # Read any remaining output
        try:
            remaining = (await proc.stdout.read()).decode(errors="replace")
            for line in remaining.split("\n"):
                line = line.strip()
                if line:
                    all_stdout_lines.append(line)
        except Exception:
            pass

        # Parse JSON_RESULT line from all collected output
        total_sent = 0
        total_429 = 0
        total_rpm = 0
        total_prompt_tokens = 0
        total_completion_tokens = 0
        for line in all_stdout_lines:
            if line.startswith("JSON_RESULT:"):
                try:
                    import json as _json
                    data = _json.loads(line.split("JSON_RESULT:", 1)[1].strip())
                    total_sent = data.get("total_sent", 0)
                    total_429 = data.get("status_429", 0)
                    total_rpm = data.get("rpm", 0)
                    total_prompt_tokens = data.get("prompt_tokens", 0)
                    total_completion_tokens = data.get("completion_tokens", 0)
                    logger.info("Burst schedule result: sent=%d 429=%d rpm=%.0f "
                                "prompt_tok=%d completion_tok=%d",
                                total_sent, total_429, total_rpm,
                                total_prompt_tokens, total_completion_tokens)
                except Exception as exc:
                    logger.warning("Failed to parse JSON_RESULT: %s", exc)
                break

        # Fallback: parse AGGREGATE RESULT if JSON_RESULT not found
        if total_sent == 0:
            in_aggregate = False
            for line in all_stdout_lines:
                if "AGGREGATE RESULT" in line:
                    in_aggregate = True
                    continue
                if in_aggregate:
                    if "Total sent:" in line:
                        total_sent = int(line.split(":")[-1].strip())
                    elif "HTTP 429:" in line:
                        total_429 = int(line.split(":")[-1].strip())
                    elif "Rate:" in line:
                        total_rpm = float(line.split(":")[-1].strip().replace(" RPM", ""))
                    elif "======" in line:
                        break

        # Update latest_metrics with accurate totals
        if total_sent > 0:
            state.latest_metrics = {
                "completed": total_sent,
                "failures": 0,
                "throttled": total_429,
                "rpm": total_rpm,
                "e2e": {"avg": None},
                "prompt_tokens": total_prompt_tokens,
                "completion_tokens": total_completion_tokens,
            }

        if state.stopping:
            state.stopping = False
            await state.broadcast({
                "event": "stopped",
                "run_count": state.run_count,
                "total_sent": total_sent,
                "throttled": total_429,
                "rpm": total_rpm,
            })
        else:
            await _record_schedule_result(sched["id"])
            await state.broadcast({
                "event": "burst_finished",
                "schedule_id": sched["id"],
                "throttled": total_429,
                "exit_code": proc.returncode,
                "total_sent": total_sent,
                "rpm": total_rpm,
            })

    asyncio.create_task(read_burst_stdout(proc))
    asyncio.create_task(read_stderr(proc))
    asyncio.create_task(wait_burst(proc))


async def _run_scheduled(sched: dict):
    """Execute a scheduled benchmark run."""
    sched["last_run"] = _now_iso()
    sched["next_run"] = _calc_next_run(sched)

    # Route to burst path if this is a burst-type schedule.
    if sched.get("schedule_type") == "burst":
        await _run_burst_scheduled(sched)
        return

    # --- 运行时安全校验 (兜底，防止已有危险调度) ---
    rate = sched["rate"]
    clients = sched.get("clients", 0) or _auto_clients(rate)
    if clients > MAX_CLIENTS:
        logger.error(
            "Schedule '%s' clients=%d exceeds MAX_CLIENTS=%d — clamping",
            sched.get("name"), clients, MAX_CLIENTS
        )
        clients = MAX_CLIENTS
    if rate < MIN_RATE:
        logger.error(
            "Schedule '%s' rate=%d below MIN_RATE=%d — clamping",
            sched.get("name"), rate, MIN_RATE
        )
        rate = MIN_RATE

    save_schedules()

    # Build config from schedule + stored key.
    state.config = {
        "base_endpoint": sched["base_endpoint"],
        "deployment": sched["deployment"],
        "api_key": state.stored_key,
        "api_version": sched.get("api_version", "2024-10-21"),
        "rate": rate,
        "clients": clients,
        "context_tokens": sched.get("context_tokens", 8000),
        "max_tokens": sched.get("max_tokens", 50),
        "duration": sched["duration_seconds"],
        "_schedule_id": sched["id"],   # marker for wait_process
    }
    state.loop_mode = False
    state.stopping = False
    state.run_count = 0
    state.reset_metrics()

    await state.broadcast({
        "event": "schedule_triggered",
        "schedule_id": sched["id"],
        "schedule_name": sched.get("name", ""),
    })
    await _start_benchmark()


async def _record_schedule_result(schedule_id: str):
    """Called by wait_process when a scheduled run finishes."""
    entry = None
    async with state._schedules_lock:
        for s in state.schedules:
            if s.get("id") == schedule_id:
                m = state.latest_metrics
                s["last_result"] = {
                    "completed": m.get("completed", 0),
                    "failures": m.get("failures", 0),
                    "throttled": m.get("throttled", 0),
                    "rpm": m.get("rpm", 0),
                    "e2e_avg": m.get("e2e", {}).get("avg") if isinstance(m.get("e2e"), dict) else None,
                    "prompt_tokens": m.get("prompt_tokens", 0),
                    "completion_tokens": m.get("completion_tokens", 0),
                    "total_tokens": m.get("prompt_tokens", 0) + m.get("completion_tokens", 0),
                    "finished_at": _now_iso(),
                }
                # Build full audit entry with more detail
                entry = {
                    "schedule_id": schedule_id,
                    "schedule_name": s.get("name", ""),
                    "deployment": s.get("deployment", ""),
                    "rate": s.get("rate"),
                    "duration_seconds": s.get("duration_seconds"),
                    "finished_at": _now_iso(),
                    "result": s["last_result"],
                }
                # Also copy full latest_metrics snapshot for audit
                if m:
                    entry["full_metrics"] = {
                        "completed": m.get("completed"),
                        "failures": m.get("failures"),
                        "throttled": m.get("throttled"),
                        "rpm": m.get("rpm"),
                        "processing": m.get("processing"),
                        "run_seconds": m.get("run_seconds"),
                        "e2e": m.get("e2e"),
                        "ttft": m.get("ttft"),
                        "tbt": m.get("tbt"),
                        "tpm": m.get("tpm"),
                        "util": m.get("util"),
                    }
                save_schedules()
                await state.broadcast({
                    "event": "schedule_result",
                    "schedule_id": schedule_id,
                    "result": s["last_result"],
                })
                break

    # Append to audit log (outside lock)
    if entry:
        _append_audit_log(entry)


# ---------------------------------------------------------------------------
# Basic Auth middleware
# ---------------------------------------------------------------------------

def check_auth(request: Request) -> bool:
    if not BENCH_AUTH:
        return True
    import base64

    auth = request.headers.get("Authorization", "")
    if not auth.startswith("Basic "):
        return False
    try:
        creds = base64.b64decode(auth[6:]).decode()
        user, _, pwd = creds.partition(":")
        return user == BENCH_AUTH_USER and pwd == BENCH_AUTH_PASS
    except Exception:
        return False


# ---------------------------------------------------------------------------
# URL builder
# ---------------------------------------------------------------------------

def build_url(base_endpoint: str, deployment: str, api_version: str) -> str:
    """Construct the full Azure OpenAI chat/completions URL."""
    base = base_endpoint.rstrip("/")
    return f"{base}/openai/deployments/{deployment}/chat/completions?api-version={api_version}"


# ---------------------------------------------------------------------------
# Process management
# ---------------------------------------------------------------------------

async def read_stdout(proc: asyncio.subprocess.Process):
    """Continuously read jsonl lines from the subprocess stdout."""
    try:
        while True:
            line = await proc.stdout.readline()
            if not line:
                break
            line = line.strip()
            if not line:
                continue
            try:
                data = json.loads(line)
                state.latest_metrics = data
                await state.broadcast(data)
            except json.JSONDecodeError:
                # non-json lines from the benchmark (banners etc.) — skip
                pass
    except Exception as exc:
        logger.warning("stdout reader error: %s", exc)


async def wait_process(proc: asyncio.subprocess.Process):
    """Wait for the subprocess to exit, then handle loop mode restart."""
    await proc.wait()
    state.process = None

    # Record result if this was a scheduled run.
    sched_id = state.config.get("_schedule_id")
    if sched_id:
        await _record_schedule_result(sched_id)

    if state.stopping:
        # User-initiated stop — don't restart.
        state.running = False
        state.stopping = False
        await state.broadcast({"event": "stopped", "run_count": state.run_count})
        return

    # Process exited on its own (duration completed).
    if state.loop_mode:
        # Auto-restart for loop mode.
        state.run_count += 1
        await state.broadcast({"event": "loop_restart", "run_count": state.run_count})
        await asyncio.sleep(1)  # brief pause between runs
        await _start_benchmark()
    else:
        state.running = False
        await state.broadcast({"event": "finished", "run_count": state.run_count})


async def _start_benchmark():
    """Internal: spawn the benchmark subprocess."""
    cfg = state.config

    env = os.environ.copy()
    # Pass the API key ONLY via environment variable — never logged, never persisted.
    env["OPENAI_API_KEY"] = cfg["api_key"]

    # NOTE: The benchmark CLI expects the BARE endpoint — it constructs the
    # /openai/deployments/<name>/chat/completions?api-version=... path itself.
    # Do NOT pass the full URL; pass only the base endpoint.
    cmd = [
        VENV_PYTHON,
        "-m", "benchmark.bench", "load",
        "--deployment", cfg["deployment"],
        "--rate", str(cfg["rate"]),
        "--clients", str(cfg.get("clients") or _auto_clients(cfg["rate"])),
        "--shape-profile", "custom",
        "--context-tokens", str(cfg["context_tokens"]),
        "--max-tokens", str(cfg["max_tokens"]),
        "--retry", "exponential",
        "--duration", str(cfg["duration"]),
        "--api-version", cfg["api_version"],
        "--output-format", "jsonl",
        cfg["base_endpoint"],  # positional: bare endpoint only
    ]

    # Mask the key value for logging.
    safe_cmd = " ".join(cmd)
    await state.broadcast({"event": "cmd", "cmd": safe_cmd})

    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=env,
    )
    state.process = proc
    state.running = True

    # Kick off readers.
    asyncio.create_task(read_stdout(proc))
    asyncio.create_task(read_stderr(proc))
    asyncio.create_task(wait_process(proc))


async def read_stderr(proc: asyncio.subprocess.Process):
    """Read stderr for diagnostics (key-safe — never expose the api key)."""
    try:
        while True:
            line = await proc.stderr.readline()
            if not line:
                break
            # Strip any accidental key leakage before broadcasting.
            safe = line.decode(errors="replace").strip()
            if state.config.get("api_key") and state.config["api_key"] in safe:
                safe = safe.replace(state.config["api_key"], "***REDACTED***")
            if safe:
                await state.broadcast({"event": "stderr", "text": safe})
    except Exception as exc:
        logger.warning("stderr reader error: %s", exc)


async def kill_process():
    """Gracefully stop the running benchmark."""
    state.stopping = True
    proc = state.process
    if proc is None:
        state.running = False
        return

    # Send SIGTERM first.
    try:
        proc.terminate()
    except ProcessLookupError:
        state.running = False
        state.process = None
        return

    # Wait up to 5 seconds for graceful shutdown.
    try:
        await asyncio.wait_for(proc.wait(), timeout=5.0)
    except asyncio.TimeoutError:
        # Force kill.
        try:
            proc.kill()
        except ProcessLookupError:
            pass
        await proc.wait()

    state.running = False
    state.process = None


# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------

app = FastAPI(title="Azure OpenAI Benchmark Panel")

# Serve static HTML (and any other assets) from the 'static' directory.
static_dir = BENCHMARK_DIR / "static"
static_dir.mkdir(exist_ok=True)


@app.get("/", response_class=HTMLResponse)
async def index():
    """Serve the single-page web console."""
    html_path = static_dir / "index.html"
    if not html_path.exists():
        return HTMLResponse("<h1>index.html not found in static/</h1>", status_code=404)
    return HTMLResponse(html_path.read_text())


# ---------------------------------------------------------------------------
# API routes
# ---------------------------------------------------------------------------

@app.post("/api/test-connection")
async def test_connection(request: Request):
    """Send a minimal chat request to verify connectivity and auth."""
    if not check_auth(request):
        raise HTTPException(status_code=401, detail="Unauthorized")

    body = await request.json()
    base_endpoint = body.get("base_endpoint", "").strip()
    deployment = body.get("deployment", "").strip()
    api_key = body.get("api_key", "").strip()
    api_version = body.get("api_version", "2024-10-21").strip()

    if not base_endpoint or not deployment or not api_key:
        raise HTTPException(status_code=400, detail="Missing required fields")

    url = build_url(base_endpoint, deployment, api_version)

    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            resp = await client.post(
                url,
                headers={
                    "api-key": api_key,
                    "Content-Type": "application/json",
                },
                json={
                    "messages": [{"role": "user", "content": "hi"}],
                    "max_tokens": 5,
                },
            )
        return {
            "status_code": resp.status_code,
            "ok": resp.status_code == 200,
            "detail": "Connection OK" if resp.status_code == 200 else _status_hint(resp.status_code),
        }
    except httpx.ConnectError:
        return {"status_code": 0, "ok": False, "detail": "Connection refused — check the endpoint URL"}
    except httpx.TimeoutException:
        return {"status_code": 0, "ok": False, "detail": "Request timed out — endpoint may be unreachable"}
    except Exception as e:
        return {"status_code": 0, "ok": False, "detail": f"Error: {e}"}


def _status_hint(code: int) -> str:
    hints = {
        401: "Unauthorized — check your API key",
        403: "Forbidden — check deployment name and permissions",
        404: "Not Found — check deployment name and endpoint URL",
        429: "Too Many Requests — rate limited, retry later",
        500: "Internal Server Error — check deployment/model configuration",
    }
    return hints.get(code, f"HTTP {code}")


@app.post("/api/start")
async def start_benchmark(request: Request):
    """Start a new benchmark run."""
    if not check_auth(request):
        raise HTTPException(status_code=401, detail="Unauthorized")

    if state.running:
        raise HTTPException(status_code=409, detail="A benchmark is already running. Stop it first.")

    body = await request.json()
    required = ["base_endpoint", "deployment", "api_key", "rate", "duration", "api_version"]
    for field in required:
        if not body.get(field):
            raise HTTPException(status_code=400, detail=f"Missing required field: {field}")

    rate = int(body["rate"])
    clients = int(body.get("clients", 0)) if body.get("clients") else _auto_clients(rate)
    duration = int(body["duration"])

    # --- 安全校验 ---
    if clients > MAX_CLIENTS:
        raise HTTPException(
            status_code=400,
            detail=f"clients ({clients}) 超过安全上限 {MAX_CLIENTS}，请降低并发数"
        )
    if rate < MIN_RATE:
        raise HTTPException(
            status_code=400,
            detail=f"rate ({rate}) 低于安全下限 {MIN_RATE} RPM，请提高速率"
        )

    # Store config in memory only (API key never persists to disk).
    state.config = {
        "base_endpoint": body["base_endpoint"].strip(),
        "deployment": body["deployment"].strip(),
        "api_key": body["api_key"].strip(),
        "api_version": body["api_version"].strip(),
        "rate": rate,
        "clients": clients,
        "context_tokens": int(body.get("context_tokens", 8000)),
        "max_tokens": int(body.get("max_tokens", 50)),
        "duration": duration,
    }
    state.loop_mode = bool(body.get("loop_mode", False))
    state.stopping = False
    state.run_count = 0
    state.reset_metrics()

    await _start_benchmark()
    await state.broadcast({"running": True, "loop_mode": state.loop_mode, "run_count": state.run_count})
    return {"status": "started", "loop_mode": state.loop_mode}


@app.post("/api/stop")
async def stop_benchmark(request: Request):
    """Stop the currently running benchmark."""
    if not check_auth(request):
        raise HTTPException(status_code=401, detail="Unauthorized")

    if not state.running:
        return {"status": "idle", "detail": "No benchmark running"}

    await kill_process()
    return {"status": "stopped"}


@app.get("/api/status")
async def get_status(request: Request):
    """Get current state and latest metrics snapshot."""
    if not check_auth(request):
        raise HTTPException(status_code=401, detail="Unauthorized")

    return {
        "running": state.running,
        "loop_mode": state.loop_mode,
        "run_count": state.run_count,
        "metrics": state.latest_metrics,
    }


@app.get("/api/metrics/stream")
async def metrics_stream(request: Request):
    """SSE endpoint streaming real-time metrics."""
    if not check_auth(request):
        raise HTTPException(status_code=401, detail="Unauthorized")

    queue: asyncio.Queue = asyncio.Queue(maxsize=256)

    # Send current state immediately.
    await queue.put({
        "running": state.running,
        "loop_mode": state.loop_mode,
        "run_count": state.run_count,
    })

    await state.add_queue(queue)

    async def generate():
        try:
            while True:
                if await request.is_disconnected():
                    break
                try:
                    data = await asyncio.wait_for(queue.get(), timeout=5.0)
                    yield f"data: {json.dumps(data)}\n\n"
                except asyncio.TimeoutError:
                    # Send keepalive comment.
                    yield ": keepalive\n\n"
        finally:
            await state.remove_queue(queue)

    return StreamingResponse(
        generate(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


# ---------------------------------------------------------------------------
# Schedule API routes
# ---------------------------------------------------------------------------

@app.get("/api/schedules")
async def list_schedules(request: Request):
    """Return all schedules (api_key never included)."""
    if not check_auth(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    return {"schedules": state.schedules, "has_key": bool(state.stored_key)}


@app.post("/api/schedules")
async def create_schedule(request: Request):
    """Create a new schedule and persist."""
    if not check_auth(request):
        raise HTTPException(status_code=401, detail="Unauthorized")

    body = await request.json()
    required = ["base_endpoint", "deployment", "rate", "duration_seconds", "interval_minutes"]
    for field in required:
        if not body.get(field):
            raise HTTPException(status_code=400, detail=f"Missing required field: {field}")

    clients = int(body.get("clients", 0)) if body.get("clients") else 0
    rate = int(body["rate"])
    duration = int(body["duration_seconds"])

    # --- 安全校验 ---
    if clients > MAX_CLIENTS:
        raise HTTPException(
            status_code=400,
            detail=f"clients ({clients}) 超过安全上限 {MAX_CLIENTS}，请降低并发数"
        )
    if rate < MIN_RATE:
        raise HTTPException(
            status_code=400,
            detail=f"rate ({rate}) 低于安全下限 {MIN_RATE} RPM，请提高速率"
        )

    sched = {
        "id": uuid.uuid4().hex[:12],
        "name": body.get("name", "").strip() or "Unnamed",
        "schedule_type": body.get("schedule_type", "bench"),  # "bench" or "burst"
        "interval_minutes": int(body["interval_minutes"]),
        "duration_seconds": duration,
        "rate": rate,
        "clients": clients,  # 0 = auto-calculate
        "context_tokens": int(body.get("context_tokens", 8000)),
        "max_tokens": int(body.get("max_tokens", 50)),
        "base_endpoint": body["base_endpoint"].strip(),
        "deployment": body["deployment"].strip(),
        "api_version": body.get("api_version", "2024-10-21").strip(),
        # Burst-mode specific params
        "burst_concurrency": int(body.get("burst_concurrency", 800)),
        "burst_workers": int(body.get("burst_workers", 2)),
        "enabled": True,
        "last_run": None,
        "last_result": None,
        "next_run": _now_iso(),  # first run: immediate (if key is set)
        "created_at": _now_iso(),
    }

    async with state._schedules_lock:
        state.schedules.append(sched)
    save_schedules()
    logger.info("Schedule '%s' created (id=%s)", sched["name"], sched["id"])
    await state.broadcast({"event": "schedules_changed"})
    return sched


@app.put("/api/schedules/{schedule_id}")
async def update_schedule(schedule_id: str, request: Request):
    """Update an existing schedule."""
    if not check_auth(request):
        raise HTTPException(status_code=401, detail="Unauthorized")

    body = await request.json()

    # --- 安全校验 ---
    new_clients = body.get("clients")
    if new_clients is not None and int(new_clients) > MAX_CLIENTS:
        raise HTTPException(
            status_code=400,
            detail=f"clients ({new_clients}) 超过安全上限 {MAX_CLIENTS}，请降低并发数"
        )
    new_rate = body.get("rate")
    if new_rate is not None and int(new_rate) < MIN_RATE:
        raise HTTPException(
            status_code=400,
            detail=f"rate ({new_rate}) 低于安全下限 {MIN_RATE} RPM，请提高速率"
        )

    async with state._schedules_lock:
        for s in state.schedules:
            if s["id"] == schedule_id:
                for field in ["name", "interval_minutes", "duration_seconds", "rate",
                              "clients", "context_tokens", "max_tokens", "base_endpoint",
                              "deployment", "api_version", "schedule_type",
                              "burst_concurrency", "burst_workers"]:
                    if field in body:
                        val = body[field]
                        if field in ("interval_minutes", "duration_seconds", "rate",
                                     "clients", "context_tokens", "max_tokens",
                                     "burst_concurrency", "burst_workers"):
                            val = int(val)
                        elif field == "name":
                            val = val.strip() or s["name"]
                        else:
                            val = str(val).strip()
                        s[field] = val
                # Recalculate next_run so interval change takes effect.
                if s.get("enabled"):
                    s["next_run"] = _calc_next_run(s)
                save_schedules()
                await state.broadcast({"event": "schedules_changed"})
                return s
    raise HTTPException(status_code=404, detail="Schedule not found")


@app.delete("/api/schedules/{schedule_id}")
async def delete_schedule(schedule_id: str, request: Request):
    """Delete a schedule."""
    if not check_auth(request):
        raise HTTPException(status_code=401, detail="Unauthorized")

    async with state._schedules_lock:
        before = len(state.schedules)
        state.schedules = [s for s in state.schedules if s["id"] != schedule_id]
        if len(state.schedules) == before:
            raise HTTPException(status_code=404, detail="Schedule not found")
    save_schedules()
    await state.broadcast({"event": "schedules_changed"})
    return {"status": "deleted"}


@app.post("/api/schedules/{schedule_id}/toggle")
async def toggle_schedule(schedule_id: str, request: Request):
    """Enable or disable a schedule."""
    if not check_auth(request):
        raise HTTPException(status_code=401, detail="Unauthorized")

    async with state._schedules_lock:
        for s in state.schedules:
            if s["id"] == schedule_id:
                s["enabled"] = not s.get("enabled", True)
                if s["enabled"]:
                    s["next_run"] = _calc_next_run(s)
                else:
                    s["next_run"] = None
                save_schedules()
                await state.broadcast({"event": "schedules_changed"})
                return s
    raise HTTPException(status_code=404, detail="Schedule not found")


@app.post("/api/set-schedule-key")
async def set_schedule_key(request: Request):
    """Store API key in memory for schedule use. NEVER persisted to disk."""
    if not check_auth(request):
        raise HTTPException(status_code=401, detail="Unauthorized")

    body = await request.json()
    key = body.get("api_key", "").strip()
    if not key:
        raise HTTPException(status_code=400, detail="API key is required")
    state.stored_key = key
    logger.info("Schedule API key updated (length=%d)", len(key))
    await state.broadcast({"event": "schedule_key_set"})
    return {"status": "ok", "has_key": True}


# ---------------------------------------------------------------------------
# Audit log API
# ---------------------------------------------------------------------------

@app.get("/api/audit")
async def get_audit_log(request: Request, schedule_id: str = None, limit: int = 100):
    """Return audit log entries. Optionally filter by schedule_id."""
    if not check_auth(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    entries = _read_audit_log(schedule_id=schedule_id if schedule_id else None, limit=limit)
    return {"entries": entries, "total": len(entries)}


@app.delete("/api/audit")
async def clear_audit_log(request: Request):
    """Clear the entire audit log. Requires confirmation query param."""
    if not check_auth(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    confirm = request.query_params.get("confirm", "")
    if confirm != "yes":
        raise HTTPException(status_code=400, detail="Add ?confirm=yes to clear audit log")
    try:
        if AUDIT_LOG_FILE.exists():
            AUDIT_LOG_FILE.write_text("")
            logger.warning("Audit log cleared")
        return {"status": "cleared"}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to clear audit log: {exc}")


# ---------------------------------------------------------------------------
# 429 trigger endpoint — uses a dedicated fast script, not the benchmark tool
# ---------------------------------------------------------------------------

@app.post("/api/trigger-429")
async def trigger_429(request: Request):
    """Run a dedicated 429-trigger script that sends requests at max speed."""
    if not check_auth(request):
        raise HTTPException(status_code=401, detail="Unauthorized")

    if state.running:
        raise HTTPException(status_code=409, detail="A benchmark is already running. Stop it first.")

    body = await request.json()
    api_key = body.get("api_key", "").strip() or state.stored_key
    if not api_key:
        raise HTTPException(status_code=400, detail="No API key available")

    endpoint = body.get("base_endpoint", "").strip()
    deployment = body.get("deployment", "").strip()
    api_version = body.get("api_version", "2025-01-01-preview").strip()
    concurrency = int(body.get("concurrency", 2000))
    duration = int(body.get("duration", 30))
    workers = int(body.get("workers", 1))

    # --- 安全校验 ---
    TRIGGER_MAX_CONCURRENCY = 3000
    TRIGGER_MAX_WORKERS = 8
    TRIGGER_MAX_TOTAL = 16000

    if workers > TRIGGER_MAX_WORKERS:
        raise HTTPException(
            status_code=400,
            detail=f"workers ({workers}) 超过安全上限 {TRIGGER_MAX_WORKERS}"
        )
    if concurrency > TRIGGER_MAX_CONCURRENCY:
        raise HTTPException(
            status_code=400,
            detail=f"concurrency ({concurrency}) 超过安全上限 {TRIGGER_MAX_CONCURRENCY}"
        )
    total = concurrency * workers
    if total > TRIGGER_MAX_TOTAL:
        raise HTTPException(
            status_code=400,
            detail=f"总并发 ({total} = {concurrency}×{workers}) 超过安全上限 {TRIGGER_MAX_TOTAL}"
        )

    if not endpoint or not deployment:
        raise HTTPException(status_code=400, detail="Missing endpoint or deployment")

    # Build the full URL
    base = endpoint.rstrip("/")
    url = f"{base}/openai/deployments/{deployment}/chat/completions?api-version={api_version}"

    # Spawn the trigger script
    trigger_script = BENCHMARK_DIR / "trigger_429.py"
    env = os.environ.copy()
    env["TRIGGER_URL"] = url
    env["TRIGGER_API_KEY"] = api_key
    env["TRIGGER_CONCURRENCY"] = str(concurrency)
    env["TRIGGER_DURATION"] = str(duration)

    logger.info("Starting 429 trigger: workers=%d concurrency=%d total=%d duration=%ds url=%s",
                workers, concurrency, total, duration, url)

    cmd = [
        VENV_PYTHON, str(trigger_script),
        "--key", api_key,
        "--endpoint", endpoint,
        "--deployment", deployment,
        "--api-version", api_version,
        "-c", str(concurrency),
        "-t", str(duration),
        "-w", str(workers),
        "--context-tokens", "10",
        "--max-tokens", "2",
    ]
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=env,
    )
    state.process = proc
    state.running = True
    state.config = {"_trigger_429": True}

    async def read_trigger_stdout(proc):
        try:
            while True:
                line = await proc.stdout.readline()
                if not line:
                    break
                text = line.decode(errors="replace").strip()
                if text:
                    await state.broadcast({"event": "trigger_stdout", "text": text})
                    logger.info("trigger_429: %s", text)
        except Exception as exc:
            logger.warning("trigger_429 stdout error: %s", exc)

    async def wait_trigger(proc):
        await proc.wait()
        state.process = None
        state.running = False
        # Parse final stats
        result = {"completed": 0, "throttled": 0, "status_200": 0}
        await state.broadcast({"event": "trigger_finished", "result": result, "exit_code": proc.returncode})
        logger.info("429 trigger finished (exit=%d)", proc.returncode)

    asyncio.create_task(read_trigger_stdout(proc))
    asyncio.create_task(read_stderr(proc))
    asyncio.create_task(wait_trigger(proc))

    await state.broadcast({"running": True, "event": "trigger_started"})
    return {"status": "started", "workers": workers, "concurrency": concurrency, "total_concurrency": total, "duration": duration}


# ---------------------------------------------------------------------------
# Run-now endpoint
# ---------------------------------------------------------------------------

@app.post("/api/schedules/{schedule_id}/run-now")
async def run_schedule_now(schedule_id: str, request: Request):
    """Manually trigger a schedule to run immediately."""
    if not check_auth(request):
        raise HTTPException(status_code=401, detail="Unauthorized")

    if state.running:
        raise HTTPException(status_code=409, detail="A benchmark is already running. Stop it first.")

    if not state.stored_key:
        raise HTTPException(status_code=400, detail="No schedule API key set. Set it first via /api/set-schedule-key")

    async with state._schedules_lock:
        sched = next((s for s in state.schedules if s["id"] == schedule_id), None)
        if not sched:
            raise HTTPException(status_code=404, detail="Schedule not found")

    logger.info("Manual trigger of schedule '%s' (id=%s)", sched.get("name"), schedule_id)
    await _run_scheduled(sched)
    return {"status": "triggered", "schedule_id": schedule_id}


# ---------------------------------------------------------------------------
# Startup — load schedules, start scheduler loop
# ---------------------------------------------------------------------------

@app.on_event("startup")
async def on_startup():
    """Load persisted schedules and start the background scheduler."""
    state.schedules = load_schedules()
    # Recalculate next_run for any enabled schedules that have it missing.
    for s in state.schedules:
        if s.get("enabled") and not s.get("next_run"):
            s["next_run"] = _calc_next_run(s)
    if state.schedules:
        save_schedules()

    state.scheduler_task = asyncio.create_task(_scheduler_loop())
    logger.info("Scheduler initialized with %d schedule(s)", len(state.schedules))


# ---------------------------------------------------------------------------
# Main entrypoint (for `python backend.py` convenience)
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("backend:app", host="0.0.0.0", port=PORT, reload=False)
