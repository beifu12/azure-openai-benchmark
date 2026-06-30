#!/usr/bin/env python3
"""
run_bench.py — 独立 CLI 压测脚本，不依赖 Web 面板。

结果会追加到 audit_log.jsonl，方便审计。

用法:
  # 通过环境变量
  export BENCH_API_KEY="your-key"
  export BENCH_ENDPOINT="https://xxx.services.ai.azure.com"
  export BENCH_DEPLOYMENT="gpt-4.1-nano"
  python run_bench.py

  # 通过命令行参数
  python run_bench.py -k <key> -e <endpoint> -d <deployment> -r 16000 -t 60

  # cron 示例 (每小时第3分钟执行):
  3 * * * * BENCH_API_KEY=xxx BENCH_ENDPOINT=https://... BENCH_DEPLOYMENT=gpt-4.1-nano /root/azure-openai-benchmark/.venv/bin/python /root/azure-openai-benchmark/run_bench.py
"""

import argparse
import json
import os
import subprocess
import sys
from datetime import datetime, timezone

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
VENV_PYTHON = os.path.join(SCRIPT_DIR, ".venv", "bin", "python")
AUDIT_LOG_FILE = os.path.join(SCRIPT_DIR, "audit_log.jsonl")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def parse_args():
    p = argparse.ArgumentParser(description="Azure OpenAI 独立压测工具")
    p.add_argument("-k", "--key",
                   default=os.getenv("BENCH_API_KEY", ""),
                   help="API Key (或 BENCH_API_KEY 环境变量)")
    p.add_argument("-e", "--endpoint",
                   default=os.getenv("BENCH_ENDPOINT", ""),
                   help="Azure OpenAI 基础 Endpoint (或 BENCH_ENDPOINT)")
    p.add_argument("-d", "--deployment",
                   default=os.getenv("BENCH_DEPLOYMENT", ""),
                   help="部署名称 (或 BENCH_DEPLOYMENT)")
    p.add_argument("-v", "--api-version",
                   default=os.getenv("BENCH_API_VERSION", "2025-01-01-preview"),
                   help="API 版本 (默认: 2025-01-01-preview)")
    p.add_argument("-r", "--rate",
                   type=int,
                   default=int(os.getenv("BENCH_RATE", "16000")),
                   help="目标速率 RPM (默认: 16000)")
    p.add_argument("-c", "--clients",
                   type=int,
                   default=int(os.getenv("BENCH_CLIENTS", "200")),
                   help="并发客户端数 (默认: 200)")
    p.add_argument("-t", "--duration",
                   type=int,
                   default=int(os.getenv("BENCH_DURATION", "60")),
                   help="每轮持续时间秒 (默认: 60)")
    p.add_argument("--context-tokens",
                   type=int,
                   default=int(os.getenv("BENCH_CONTEXT_TOKENS", "900")),
                   help="上下文 Token 数 (默认: 900)")
    p.add_argument("--max-tokens",
                   type=int,
                   default=int(os.getenv("BENCH_MAX_TOKENS", "50")),
                   help="最大输出 Token 数 (默认: 50)")
    p.add_argument("-n", "--name",
                   default=os.getenv("BENCH_SCHEDULE_NAME", "cli-cron-run"),
                   help="任务名称，用于审计日志 (默认: cli-cron-run)")
    p.add_argument("--no-audit",
                   action="store_true",
                   help="不写入审计日志")
    return p.parse_args()


def write_audit(entry: dict):
    try:
        with open(AUDIT_LOG_FILE, "a") as f:
            f.write(json.dumps(entry, default=str) + "\n")
        print(f"审计条目已写入: {AUDIT_LOG_FILE}")
    except Exception as e:
        print(f"警告: 写入审计日志失败: {e}", file=sys.stderr)


def parse_last_jsonl(lines: list[str]) -> dict:
    """从 jsonl 输出中提取最后一行 JSON 作为最终统计。"""
    for line in reversed(lines):
        line = line.strip()
        if not line:
            continue
        try:
            return json.loads(line)
        except json.JSONDecodeError:
            continue
    return {}


def main():
    args = parse_args()

    # 校验
    if not args.key:
        print("错误: 未设置 API Key。使用 -k 或 BENCH_API_KEY 环境变量。", file=sys.stderr)
        sys.exit(1)
    if not args.endpoint:
        print("错误: 未设置 Endpoint。使用 -e 或 BENCH_ENDPOINT 环境变量。", file=sys.stderr)
        sys.exit(1)
    if not args.deployment:
        print("错误: 未设置 Deployment。使用 -d 或 BENCH_DEPLOYMENT 环境变量。", file=sys.stderr)
        sys.exit(1)
    if not os.path.exists(VENV_PYTHON):
        print(f"错误: 未找到 venv Python: {VENV_PYTHON}", file=sys.stderr)
        sys.exit(1)

    # --- 安全限制 ---
    MAX_CLIENTS = 500
    MIN_RATE = 60

    if args.clients > MAX_CLIENTS:
        print(f"错误: --clients ({args.clients}) 超过安全上限 {MAX_CLIENTS}，已拒绝执行。",
              file=sys.stderr)
        sys.exit(1)
    if args.rate < MIN_RATE:
        print(f"错误: --rate ({args.rate}) 低于安全下限 {MIN_RATE} RPM，已拒绝执行。",
              file=sys.stderr)
        sys.exit(1)

    started_at = now_iso()

    cmd = [
        VENV_PYTHON, "-m", "benchmark.bench", "load",
        "--deployment", args.deployment,
        "--rate", str(args.rate),
        "--clients", str(args.clients),
        "--shape-profile", "custom",
        "--context-tokens", str(args.context_tokens),
        "--max-tokens", str(args.max_tokens),
        "--retry", "exponential",
        "--duration", str(args.duration),
        "--api-version", args.api_version,
        "--output-format", "jsonl",
        args.endpoint,
    ]

    print("=" * 51)
    print("  Azure OpenAI 压测 — CLI 模式")
    print("=" * 51)
    print(f"  任务名:     {args.name}")
    print(f"  Endpoint:   {args.endpoint}")
    print(f"  Deployment: {args.deployment}")
    print(f"  速率:       {args.rate} RPM")
    print(f"  并发:       {args.clients}")
    print(f"  时长:       {args.duration}s")
    print(f"  上下文:     {args.context_tokens} tokens")
    print(f"  最大输出:   {args.max_tokens} tokens")
    print(f"  开始时间:   {started_at}")
    print(f"  CMD: {' '.join(cmd)}")
    print("=" * 51)
    print()

    # 运行压测，捕获输出
    env = os.environ.copy()
    env["OPENAI_API_KEY"] = args.key

    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        env=env,
    )

    finished_at = now_iso()
    stdout_lines = result.stdout.split("\n") if result.stdout else []
    stderr_text = result.stderr if result.stderr else ""

    # 解析最终统计
    final_stats = parse_last_jsonl(stdout_lines)

    # 打印 stderr（如果有）
    if stderr_text:
        # 过滤掉 key，防止泄露
        safe_stderr = stderr_text.replace(args.key, "***REDACTED***")
        print("--- stderr ---")
        for line in safe_stderr.strip().split("\n")[-10:]:
            print(f"  {line}")
        print()

    # 提取指标
    completed = final_stats.get("completed", 0)
    failures = final_stats.get("failures", 0)
    throttled = final_stats.get("throttled", 0)
    rpm_val = final_stats.get("rpm", 0)
    run_secs = final_stats.get("run_seconds", 0)

    e2e = final_stats.get("e2e", {})
    ttft = final_stats.get("ttft", {})
    tbt = final_stats.get("tbt", {})
    tpm = final_stats.get("tpm", {})
    util = final_stats.get("util", {})

    e2e_avg = e2e.get("avg") if isinstance(e2e, dict) else None
    ttft_avg = ttft.get("avg") if isinstance(ttft, dict) else None
    tbt_avg = tbt.get("avg") if isinstance(tbt, dict) else None
    tpm_total = tpm.get("total") if isinstance(tpm, dict) else None
    util_avg = util.get("avg") if isinstance(util, dict) else None

    # 打印摘要
    print("=" * 51)
    print("  压测完成")
    print("=" * 51)
    print(f"  结束时间:  {finished_at}")
    print(f"  退出码:    {result.returncode}")
    print(f"  完成:      {completed}")
    print(f"  失败:      {failures}")
    print(f"  限流:      {throttled}")
    print(f"  实际 RPM:  {rpm_val}")
    print(f"  E2E 均值:  {e2e_avg} ms" if e2e_avg is not None else "  E2E 均值:  n/a")
    print(f"  TTFT 均值: {ttft_avg} ms" if ttft_avg is not None else "  TTFT 均值: n/a")
    print(f"  TPM:       {tpm_total}" if tpm_total is not None else "  TPM:       n/a")
    print(f"  利用率:    {util_avg}" if util_avg is not None else "  利用率:    n/a")
    print("=" * 51)

    # 写入审计日志
    if not args.no_audit:
        audit_entry = {
            "schedule_name": args.name,
            "deployment": args.deployment,
            "rate": args.rate,
            "clients": args.clients,
            "duration_seconds": args.duration,
            "context_tokens": args.context_tokens,
            "max_tokens": args.max_tokens,
            "started_at": started_at,
            "finished_at": finished_at,
            "exit_code": result.returncode,
            "result": {
                "completed": completed,
                "failures": failures,
                "throttled": throttled,
                "rpm": rpm_val,
                "e2e_avg": e2e_avg,
                "finished_at": finished_at,
            },
            "full_metrics": {
                "completed": completed,
                "failures": failures,
                "throttled": throttled,
                "rpm": rpm_val,
                "run_seconds": run_secs,
                "e2e_avg": e2e_avg,
                "ttft_avg": ttft_avg,
                "tbt_avg": tbt_avg,
                "tpm_total": tpm_total,
                "util_avg": util_avg,
            },
        }
        write_audit(audit_entry)

    # 告警
    if throttled > 0:
        print(f"\n⚠ 警告: 检测到 {throttled} 次限流 (429)，建议降低速率或增加容量。")
    if result.returncode != 0:
        print(f"\n⚠ 警告: 压测进程异常退出 (exit code={result.returncode})")

    sys.exit(result.returncode)


if __name__ == "__main__":
    main()
