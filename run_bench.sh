#!/usr/bin/env bash
# ============================================================================
# run_bench.sh — CLI 压测薄壳，委托给 run_bench.py
#
# cron 示例 (每小时第3分钟):
# 3 * * * * BENCH_API_KEY=xxx BENCH_ENDPOINT=https://... BENCH_DEPLOYMENT=gpt-4.1-nano /root/azure-openai-benchmark/run_bench.sh
# ============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "$SCRIPT_DIR/.venv/bin/python" "$SCRIPT_DIR/run_bench.py" "$@"
