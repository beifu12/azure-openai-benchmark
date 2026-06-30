#!/usr/bin/env python3
"""
trigger_429.py — 纯 burst 模式触发 Azure OpenAI 429 限流。

支持多进程并行（多管道）：
  每个 worker 独立运行一个 asyncio event loop，互不干扰。
  用法: 由 backend.py 的 /api/trigger-429 调用，或直接 CLI。

CLI 示例:
  # 单进程 2000 并发
  python trigger_429.py -e https://xxx -d gpt-4.1-nano -c 2000 -t 30

  # 4 个进程，每个 1500 并发 (总计 6000)
  python trigger_429.py -e https://xxx -d gpt-4.1-nano -c 1500 -t 30 -w 4
"""

import argparse
import asyncio
import json as _json
import multiprocessing
import os
import re
import sys
import time
from collections import defaultdict

import aiohttp

# ---------------------------------------------------------------------------
# 安全常量 — 基于 VM 容量计算
# ---------------------------------------------------------------------------
# 2 核 CPU, 28K 临时端口, 1M FD
# 每个 TLS 连接 ~0.5-1s，2000 并发 ≈ 4-8 万 RPM
# 单进程上限 3000，多进程总并发建议 ≤ 8000
MAX_CONCURRENCY_PER_WORKER = 3000
MAX_TOTAL_CONCURRENCY = 16000
MAX_WORKERS = 8


def parse_args():
    p = argparse.ArgumentParser(
        description="Azure OpenAI 429 触发工具 — 支持多进程并行"
    )
    p.add_argument("--key", default=os.getenv("TRIGGER_API_KEY", ""))
    p.add_argument("--endpoint", required=True)
    p.add_argument("--deployment", required=True)
    p.add_argument("--api-version", default="2025-01-01-preview")
    p.add_argument("-c", "--concurrency", type=int, default=2000,
                   help=f"每个 worker 的并发数 (上限 {MAX_CONCURRENCY_PER_WORKER})")
    p.add_argument("-t", "--duration", type=int, default=30,
                   help="持续时间秒")
    p.add_argument("-w", "--workers", type=int, default=1,
                   help=f"并行 worker 进程数 (上限 {MAX_WORKERS})")
    p.add_argument("--context-tokens", type=int, default=10)
    p.add_argument("--max-tokens", type=int, default=2)
    args = p.parse_args()

    # --- 安全校验 ---
    if args.workers > MAX_WORKERS:
        print(f"ERROR: workers ({args.workers}) exceeds MAX_WORKERS ({MAX_WORKERS})",
              flush=True)
        sys.exit(1)
    if args.concurrency > MAX_CONCURRENCY_PER_WORKER:
        print(f"ERROR: concurrency ({args.concurrency}) exceeds "
              f"MAX_CONCURRENCY_PER_WORKER ({MAX_CONCURRENCY_PER_WORKER})",
              flush=True)
        sys.exit(1)
    total = args.concurrency * args.workers
    if total > MAX_TOTAL_CONCURRENCY:
        print(f"ERROR: total concurrency ({total} = {args.concurrency}×{args.workers}) "
              f"exceeds MAX_TOTAL_CONCURRENCY ({MAX_TOTAL_CONCURRENCY})",
              flush=True)
        sys.exit(1)

    return args


# ---------------------------------------------------------------------------
# Template-based prompt generator — combinatorial variety for realistic load
# ---------------------------------------------------------------------------

_TASK_TEMPLATES = [
    "Review the following {domain} {component} for bugs, performance issues, and security vulnerabilities. Pay special attention to {concern_1} and {concern_2}. For each finding, provide severity level, impact analysis, and a concrete fix with code examples where applicable.",
    "Design a comprehensive {component} for a {domain} platform serving {scale} users. Include: detailed architecture diagrams (described in text), technology stack selection with trade-off analysis, data model with entity relationships, API contract specifications, deployment strategy, monitoring and alerting plan, and cost estimation for cloud infrastructure.",
    "Optimize the {component} of an existing {domain} system that currently handles {scale} requests per minute. The current bottleneck is {concern_1}. Analyze root causes with profiling data interpretation, propose at least 3 alternative solutions with complexity and impact ratings, recommend the best approach with implementation steps, and estimate the expected performance improvement.",
    "Perform a comprehensive security audit of a {component} within a {domain} context. Evaluate threats including {concern_1}, {concern_2}, and OWASP Top 10 vulnerabilities. Produce a risk matrix with likelihood and impact scores, prioritized remediation roadmap, and specific configuration changes or code patches for each finding.",
    "Compare and contrast {tech_a} vs {tech_b} for building a {component} in a {domain} environment. Evaluate: learning curve, performance at scale ({scale} users), ecosystem maturity, operational complexity, cost at scale, community support, and hiring availability. Provide a decision matrix with weighted scores and a final recommendation with migration path if switching.",
    "Write a detailed postmortem analysis for a production outage in a {domain} system. The incident involved {concern_1} and {concern_2}, causing {scale} minutes of downtime affecting {scale} users. Include: timeline, root cause analysis with 5-whys, impact assessment, immediate fixes applied, long-term prevention measures, and improvements to monitoring, alerting, and runbooks.",
    "Design a data migration strategy for moving {scale} records from a legacy {domain} system to a modern {component} architecture. Address: zero-downtime migration with dual-write pattern, data validation and reconciliation, rollback plan, schema transformation rules, performance optimization for bulk transfers, and cutover checklist with acceptance criteria.",
    "Create an incident response playbook for a {domain} platform covering {concern_1} and {concern_2} scenarios. Include: severity classification matrix, on-call escalation paths, communication templates for stakeholders and customers, diagnostic runbooks with specific commands, rollback and mitigation procedures, post-incident review template, and integration with PagerDuty/Slack.",
    "Evaluate the accessibility and UX of a {component} in a {domain} application. Audit against WCAG 2.2 AA standards covering: keyboard navigation, screen reader compatibility, color contrast ratios, focus management, form error handling, and responsive design breakpoints. Provide specific fixes with before/after code snippets.",
    "Propose a multi-region disaster recovery strategy for a {domain} platform. Requirements: RPO of {scale} seconds, RTO of {scale} minutes, active-active or active-passive architecture, data replication approach, traffic failover mechanism with DNS and BGP, regional capacity planning, chaos engineering test plan, and compliance with data residency requirements.",
]

_DOMAINS = [
    "healthcare electronic health records", "fintech payment processing",
    "e-commerce marketplace", "ride-sharing and logistics",
    "social media content moderation", "online education and MOOCs",
    "cybersecurity threat intelligence", "insurance claims processing",
    "real estate property management", "agricultural IoT and precision farming",
    "automotive telematics", "telecommunications network management",
    "energy grid monitoring", "pharmaceutical drug discovery",
    "legal document management", "human resources and recruiting",
    "supply chain and inventory", "gaming and esports",
    "streaming media and CDN", "government digital services",
    "airline reservation system", "hotel and hospitality booking",
    "banking core transaction processing", "cryptocurrency exchange",
    "sports analytics and fantasy league", "music creation and distribution",
    "video conferencing and collaboration", "customer support and ticketing",
    "warehouse automation and robotics", "climate monitoring and weather prediction",
]

_COMPONENTS = [
    "authentication and authorization module", "REST API gateway",
    "real-time notification service", "search and recommendation engine",
    "data processing pipeline", "payment integration service",
    "user profile and identity management", "content management system",
    "analytics dashboard and reporting", "message queue and event bus",
    "file storage and CDN integration", "rate limiting and throttling layer",
    "feature flag and experimentation platform", "audit logging and compliance system",
    "mobile push notification service", "third-party API integration hub",
    "database sharding and replication layer", "session management service",
    "background job scheduling system", "A/B testing and experimentation framework",
]

_CONCERNS = [
    "race conditions under high concurrency", "SQL injection in dynamic query builders",
    "JWT token misuse and improper validation", "memory leaks in long-running connections",
    "improper error handling leaking sensitive data", "missing rate limiting on public endpoints",
    "insecure deserialization of user input", "cascading failures from missing circuit breakers",
    "insufficient input validation and sanitization", "broken object-level authorization checks",
    "N+1 query performance degradation", "cache invalidation consistency issues",
    "distributed transaction atomicity failures", "TLS certificate expiration and rotation",
    "API version deprecation without migration path", "improper secrets management in CI/CD",
    "WebSocket connection state corruption", "server-side request forgery vectors",
    "XML external entity injection in legacy parsers", "deadlock in distributed lock management",
]

_TECH_STACKS = [
    "Kubernetes with Istio service mesh", "AWS Lambda with API Gateway",
    "Google Cloud Run with Cloud SQL", "Azure Kubernetes Service with Cosmos DB",
    "Django with PostgreSQL and Redis", "Spring Boot with Kafka and Cassandra",
    "Node.js Express with MongoDB Atlas", "Go microservices with NATS and CockroachDB",
    "Rust with Actix-web and ClickHouse", "Elixir Phoenix with PostgreSQL PubSub",
    "FastAPI with Celery and RabbitMQ", "Next.js with Vercel Edge Functions",
    "Ruby on Rails with Sidekiq", "Apache Flink with Kafka and S3 data lake",
    "gRPC microservices with Envoy proxy", "GraphQL federation with Apollo Router",
]

_SCALES = [
    "100,000", "500,000", "1 million", "5 million",
    "10 million", "50 million", "100 million",
]

_prompt_generation_index = 0


def _get_rotating_prompt(target_tokens: int) -> str:
    """Generate a unique prompt from template combinations, cycling deterministically."""
    global _prompt_generation_index
    if target_tokens <= 10:
        return "hi"

    idx = _prompt_generation_index
    _prompt_generation_index += 1

    # Deterministic but varied selection based on index
    template = _TASK_TEMPLATES[idx % len(_TASK_TEMPLATES)]
    domain = _DOMAINS[idx % len(_DOMAINS)]
    component = _COMPONENTS[(idx * 7) % len(_COMPONENTS)]
    concern_1 = _CONCERNS[(idx * 13) % len(_CONCERNS)]
    concern_2 = _CONCERNS[(idx * 17 + 5) % len(_CONCERNS)]
    scale = _SCALES[(idx * 3) % len(_SCALES)]
    tech_a = _TECH_STACKS[(idx * 11) % len(_TECH_STACKS)]
    tech_b = _TECH_STACKS[(idx * 19 + 3) % len(_TECH_STACKS)]

    prompt = template.format(
        domain=domain, component=component,
        concern_1=concern_1, concern_2=concern_2,
        scale=scale, tech_a=tech_a, tech_b=tech_b,
    )

    # Trim to target_tokens (~4 chars per token)
    target_chars = target_tokens * 4
    if len(prompt) > target_chars:
        prompt = prompt[:target_chars]

    return prompt


# ---------------------------------------------------------------------------
# Worker process
# ---------------------------------------------------------------------------


def _worker_main(args_dict: dict, worker_id: int, result_queue: multiprocessing.Queue):
    """Entry point for a worker process. Runs its own event loop."""
    try:
        result = asyncio.run(_worker_async(args_dict, worker_id))
        result_queue.put({"worker_id": worker_id, "ok": True, **result})
    except Exception as exc:
        result_queue.put({"worker_id": worker_id, "ok": False, "error": str(exc)})


async def _worker_async(args: dict, worker_id: int) -> dict:
    """Single worker's async loop — fully independent from other workers."""
    key = args["key"]
    base = args["endpoint"].rstrip("/")
    url = (f"{base}/openai/deployments/{args['deployment']}"
           f"/chat/completions?api-version={args['api_version']}")
    headers = {"api-key": key, "Content-Type": "application/json"}
    # Generate a realistic prompt that consumes ~context_tokens tokens.
    # Rotate through a diverse set of prompts for realistic load testing.
    prompt_tokens = args.get("context_tokens", 100)
    prompt_text = _get_rotating_prompt(prompt_tokens)

    concurrency = args["concurrency"]
    duration = args["duration"]
    max_tokens = args["max_tokens"]

    sent = 0
    done = 0
    status_counts = defaultdict(int)
    errors = 0
    prompt_tokens_total = 0
    completion_tokens_total = 0
    sem = asyncio.Semaphore(concurrency)
    start_time = time.time()
    end_time = start_time + duration
    first_429_at = None
    prefix = f"[W{worker_id}]"

    async def send_one(session: aiohttp.ClientSession):
        nonlocal done, errors, first_429_at
        nonlocal prompt_tokens_total, completion_tokens_total
        # Rotate prompt per request for realistic load diversity
        req_body = {
            "messages": [{"role": "user", "content": _get_rotating_prompt(args.get("context_tokens", 100))}],
            "max_completion_tokens": max_tokens,
            "stream": True,
            "stream_options": {"include_usage": True},
        }
        try:
            async with session.post(
                url, headers=headers, json=req_body,
                timeout=aiohttp.ClientTimeout(total=30)
            ) as resp:
                s = resp.status
                raw_body = b""
                if s == 200:
                    raw_body = await resp.content.read()
                else:
                    async for _ in resp.content:
                        pass
                status_counts[s] += 1
                if s == 429 and first_429_at is None:
                    first_429_at = time.time() - start_time
                # Extract token usage from SSE stream (last data chunk has usage)
                if s == 200 and raw_body:
                    try:
                        text = raw_body.decode(errors="replace")
                        for line in text.split("\n"):
                            if line.startswith("data: ") and '"usage"' in line:
                                data_str = line[6:]  # strip "data: "
                                if data_str == "[DONE]":
                                    continue
                                try:
                                    chunk_data = _json.loads(data_str)
                                    usage = chunk_data.get("usage", {})
                                    if usage:
                                        prompt_tokens_total += usage.get("prompt_tokens", 0)
                                        completion_tokens_total += usage.get("completion_tokens", 0)
                                except Exception:
                                    pass
                    except Exception:
                        pass
        except (asyncio.TimeoutError, aiohttp.ClientError):
            errors += 1
        except Exception:
            errors += 1
        finally:
            done += 1
            sem.release()

    conn = aiohttp.TCPConnector(limit=0, ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=conn) as session:
        print(f"{prefix} START: concurrency={concurrency} duration={duration}s",
              flush=True)

        last_report = start_time
        while time.time() < end_time:
            await sem.acquire()
            asyncio.create_task(send_one(session))
            sent += 1

            now = time.time()
            if now - last_report >= 2.0:
                elapsed = now - start_time
                c429 = status_counts.get(429, 0)
                c200 = status_counts.get(200, 0)
                in_flight = sent - done
                rate = sent / elapsed * 60 if elapsed > 0 else 0
                print(f"{prefix} [{elapsed:4.0f}s] sent={sent:5d} done={done:5d} "
                      f"flight={in_flight:4d} rate={rate:.0f}/min "
                      f"200={c200:5d} 429={c429:4d} err={errors}",
                      flush=True)
                last_report = now

        print(f"{prefix} BURST END: sent={sent}", flush=True)

        # Drain remaining
        drain_start = time.time()
        while done < sent and time.time() - drain_start < 30:
            await asyncio.sleep(0.5)

    elapsed = time.time() - start_time
    c429 = status_counts.get(429, 0)
    c200 = status_counts.get(200, 0)
    c_other = sum(v for k, v in status_counts.items() if k not in (200, 429))
    rate = sent / elapsed * 60 if elapsed > 0 else 0

    print(f"{prefix} DONE: elapsed={elapsed:.1f}s sent={sent} done={done} "
          f"rate={rate:.0f}/min 200={c200} 429={c429} other={c_other} err={errors}",
          flush=True)

    return {
        "sent": sent,
        "done": done,
        "status_200": c200,
        "status_429": c429,
        "status_other": c_other,
        "errors": errors,
        "elapsed": elapsed,
        "rate": rate,
        "first_429_at": first_429_at,
        "prompt_tokens": prompt_tokens_total,
        "completion_tokens": completion_tokens_total,
    }


# ---------------------------------------------------------------------------
# Main process — spawn workers, aggregate results
# ---------------------------------------------------------------------------


async def main():
    args = parse_args()
    if not args.key:
        print("ERROR: no API key", flush=True)
        sys.exit(1)

    num_workers = args.workers

    if num_workers == 1:
        # Single-process path — no multiprocessing overhead.
        result = await _worker_async({
            "key": args.key,
            "endpoint": args.endpoint,
            "deployment": args.deployment,
            "api_version": args.api_version,
            "concurrency": args.concurrency,
            "duration": args.duration,
            "max_tokens": args.max_tokens,
            "context_tokens": args.context_tokens,
        }, worker_id=0)
        results = [{"worker_id": 0, "ok": True, **result}]
        _print_aggregate(results)
        _print_json_result(results)
        return 0 if result["status_429"] > 0 else 1

    # Multi-process path.
    print(f"=== SPAWNING {num_workers} WORKERS × {args.concurrency} concurrency "
          f"= {num_workers * args.concurrency} total ===",
          flush=True)

    args_dict = {
        "key": args.key,
        "endpoint": args.endpoint,
        "deployment": args.deployment,
        "api_version": args.api_version,
        "concurrency": args.concurrency,
        "duration": args.duration,
        "max_tokens": args.max_tokens,
        "context_tokens": args.context_tokens,
    }

    ctx = multiprocessing.get_context("spawn")
    result_queue = ctx.Queue()
    processes = []

    for wid in range(num_workers):
        p = ctx.Process(target=_worker_main, args=(args_dict, wid, result_queue))
        p.start()
        processes.append(p)

    # Wait for all workers.
    for p in processes:
        p.join()

    # Collect results.
    results = []
    while not result_queue.empty():
        try:
            results.append(result_queue.get_nowait())
        except Exception:
            break

    _print_aggregate(results)
    _print_json_result(results)
    total_429 = sum(r.get("status_429", 0) for r in results if r.get("ok"))
    return 0 if total_429 > 0 else 1


def _print_aggregate(results: list[dict]):
    """Print a combined summary across all workers."""
    ok_results = [r for r in results if r.get("ok")]
    failed = len(results) - len(ok_results)

    total_sent = sum(r.get("sent", 0) for r in ok_results)
    total_done = sum(r.get("done", 0) for r in ok_results)
    total_200 = sum(r.get("status_200", 0) for r in ok_results)
    total_429 = sum(r.get("status_429", 0) for r in ok_results)
    total_other = sum(r.get("status_other", 0) for r in ok_results)
    total_err = sum(r.get("errors", 0) for r in ok_results)

    # Weighted average rate
    total_rate = sum(r.get("rate", 0) for r in ok_results)

    first_429 = None
    for r in ok_results:
        t = r.get("first_429_at")
        if t is not None and (first_429 is None or t < first_429):
            first_429 = t

    print("=" * 55, flush=True)
    print("  AGGREGATE RESULT", flush=True)
    print("=" * 55, flush=True)
    print(f"  Workers:       {len(ok_results)} ok, {failed} failed", flush=True)
    print(f"  Total sent:    {total_sent}", flush=True)
    print(f"  Total done:    {total_done}", flush=True)
    print(f"  HTTP 200:      {total_200}", flush=True)
    print(f"  HTTP 429:      {total_429}", flush=True)
    print(f"  HTTP other:    {total_other}", flush=True)
    print(f"  Errors:        {total_err}", flush=True)
    print(f"  Rate:          {total_rate:.0f} RPM", flush=True)
    if first_429 is not None:
        print(f"  First 429 at:  {first_429:.1f}s", flush=True)
    else:
        print(f"  First 429 at:  NEVER", flush=True)
    print("=" * 55, flush=True)


def _print_json_result(results: list[dict]):
    """Print a machine-parseable JSON summary line for backend consumption."""
    ok_results = [r for r in results if r.get("ok")]
    total_sent = sum(r.get("sent", 0) for r in ok_results)
    total_429 = sum(r.get("status_429", 0) for r in ok_results)
    total_rate = sum(r.get("rate", 0) for r in ok_results)
    first_429 = None
    for r in ok_results:
        t = r.get("first_429_at")
        if t is not None and (first_429 is None or t < first_429):
            first_429 = t
    summary = {
        "total_sent": total_sent,
        "total_done": sum(r.get("done", 0) for r in ok_results),
        "status_200": sum(r.get("status_200", 0) for r in ok_results),
        "status_429": total_429,
        "status_other": sum(r.get("status_other", 0) for r in ok_results),
        "errors": sum(r.get("errors", 0) for r in ok_results),
        "rpm": total_rate,
        "first_429_at": first_429,
        "workers": len(ok_results),
        "failed_workers": len(results) - len(ok_results),
        "prompt_tokens": sum(r.get("prompt_tokens", 0) for r in ok_results),
        "completion_tokens": sum(r.get("completion_tokens", 0) for r in ok_results),
    }
    import json as _json
    print(f"JSON_RESULT: {_json.dumps(summary)}", flush=True)


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
