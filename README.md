# Azure OpenAI 压测工具 — 订阅 Tier 提升方案

> ⚠️ **本项目代码仅供测试使用，不可用于生产环境。**

> ⚠️ **本工具不支持测试超过 900 PTU 的实例，更大规模请使用 JMeter/Gatling 等工具。**

## 背景：解决 Azure Foundry Tier 1 的困扰

使用 Azure AI Foundry 时，新订阅默认处于 **Tier 1（最低配额层级）**，Token 每分钟限额（TPM）极低，几乎无法调用任何模型，严重影响开发和使用体验。

Azure 的配额提升机制依赖**实际请求量** —— 系统会根据你的历史调用量自动将订阅从 Tier 1 逐步升级至 Tier 5。但 Tier 1 的限额太低，正常调用连起步都困难，形成了"死锁"。

**本项目的核心目的**：通过持续、稳定的 API 请求压测，快速累积调用量，将 Azure Foundry 订阅从 **Tier 1 养至 Tier 5**，解锁完整的模型调用能力。

### 原理

```
Tier 1 (TPM 极低) ──持续请求──▶ Tier 2 ──持续请求──▶ ... ──▶ Tier 5 (TPM 充足)
         ↑                                                        ↑
    新订阅默认                                          Token 配额大幅提升
    几乎无法使用                                        可正常调用所有模型
```

- 使用小 Token 的轻量请求（10 tokens 上下文 + 2 tokens 输出），最大化请求次数
- Burst 模式可快速触发 429 限流，让 Azure 感知到"高负载需求"
- 定时调度确保持续运行，加速 Tier 提升进程
- `gpt-4.1-nano` 等低延迟模型是理想选择，成本低、响应快

---

基于 Microsoft Azure 官方 Benchmark 工具的增强版，新增加 **Web 控制台**、**Burst 并发模式**、**定时调度**、**独立 CLI 压测** 等功能。

## 新增功能

| 功能 | 说明 |
|------|------|
| **Web 控制台** | 浏览器可视化面板，实时图表、一键启停、Loop 模式 |
| **Burst 模式** | 多进程高并发冲击，快速触发 429 限流阈值 |
| **定时调度** | 创建定时压测任务，按间隔自动执行并记录审计日志 |
| **独立 CLI** | `run_bench.py` 可直接在 cron 中使用，不依赖 Web 面板 |
| **SSE 实时推送** | 压测指标通过 Server-Sent Events 实时推送到浏览器 |

## 目录结构

```
.
├── backend.py                 # FastAPI Web 后端
├── static/index.html          # Web 控制台前端 (Vanilla JS)
├── trigger_429.py             # Burst 并发冲击脚本 (多进程)
├── run_bench.py               # 独立 CLI 压测工具 (可 cron)
├── run_bench.sh               # CLI 压测 Shell 封装
├── test.sh                    # 快速测试脚本
├── schedules.json             # 定时任务配置 (示例)
├── benchmark/                 # 原始 Benchmark 核心模块
│   ├── bench.py               #   主入口
│   ├── loadcmd.py             #   负载命令
│   ├── oairequester.py        #   OpenAI 请求器
│   ├── asynchttpexecuter.py   #   异步 HTTP 执行器
│   ├── statsaggregator.py     #   统计聚合器
│   ├── ratelimiting.py        #   速率限制
│   ├── oaitokenizer.py        #   Token 计算
│   └── tokenizecmd.py         #   Token 计算命令
├── tests/                     # 测试文件
├── Dockerfile                 # Docker 构建
├── requirements.txt           # Python 依赖
└── .devcontainer/             # VS Code Dev Container 配置
```

## 快速开始

### 环境准备

1. Azure OpenAI 服务资源，并部署模型（推荐 `gpt-4.1-nano` 等低延迟模型）
2. Python 3.11+

### 安装

```bash
# 创建虚拟环境
python3 -m venv .venv
source .venv/bin/activate

# 安装依赖
pip install -r requirements.txt
```

### Docker

```bash
docker build -t azure-openai-benchmark .
docker run azure-openai-benchmark load --help
```

## 使用方式

### 1. CLI 模式

```bash
# 基础压测：1000 RPM，200 并发，持续 120 秒
python -m benchmark.bench load \
    --deployment gpt-4.1-nano \
    --rate 1000 \
    --clients 200 \
    --shape custom \
    --context-tokens 8000 \
    --max-tokens 50 \
    --retry exponential \
    --duration 120 \
    --api-version 2024-10-21 \
    https://YOUR-RESOURCE.openai.azure.com
```

### 2. 独立 CLI 压测 (`run_bench.py`)

适合在 cron 中使用：

```bash
# 通过环境变量
export OPENAI_API_KEY="your-key"
python run_bench.py -e https://YOUR-RESOURCE.openai.azure.com -d gpt-4.1-nano -r 16000 -t 60

# cron 示例 (每小时执行)
3 * * * * OPENAI_API_KEY=xxx python /path/to/run_bench.py -e https://... -d gpt-4.1-nano -r 16000 -t 60
```

参数说明：

| 参数 | 简写 | 默认值 | 说明 |
|------|------|--------|------|
| `--key` | `-k` | 环境变量 `OPENAI_API_KEY` | API 密钥 |
| `--endpoint` | `-e` | — | Azure OpenAI 端点地址 |
| `--deployment` | `-d` | — | 部署名称 |
| `--rate` | `-r` | 16000 | 目标 RPM |
| `--clients` | `-c` | 200 | 并发客户端数 |
| `--duration` | `-t` | 60 | 持续时间（秒） |
| `--context-tokens` | — | 900 | 上下文 Token 数 |
| `--max-tokens` | — | 50 | 最大输出 Token 数 |

### 3. Web 控制台

```bash
source .venv/bin/activate
uvicorn backend:app --host 0.0.0.0 --port 8080
```

然后浏览器打开 `http://<your-ip>:8080`

#### 功能

- **参数配置**：浏览器中填写 Endpoint、Deployment、API Key、Rate 等
- **连接测试**：一键验证配置是否正确
- **启停控制**：Start / Stop 按钮，支持 Loop 模式自动循环
- **实时指标**：SSE 推送 RPM、429 次数、延迟等
- **限流高亮**：429 限流次数醒目标红，方便调参
- **定时调度**：创建定时任务，按间隔自动执行

#### 安全建议

- **密钥仅在内存中**：API Key 只存在后端进程内存，绝不写入磁盘
- **网络限制**：NSG 规则限制仅允许你的 IP 访问 8080 端口
- **可选 Basic Auth**：
  ```bash
  export BENCH_AUTH=on
  export BENCH_AUTH_USER=admin
  export BENCH_AUTH_PASS=<strong-password>
  ```

### 4. Burst 并发冲击 (`trigger_429.py`)

用于快速探测限流阈值：

```bash
# 单进程 2000 并发，持续 30 秒
python trigger_429.py -e https://YOUR-RESOURCE.openai.azure.com -d gpt-4.1-nano -c 2000 -t 30

# 4 个进程，每个 1500 并发（总计 6000）
python trigger_429.py -e https://YOUR-RESOURCE.openai.azure.com -d gpt-4.1-nano -c 1500 -t 30 -w 4
```

安全上限：单进程 3000 并发，最多 8 进程，总并发 ≤ 16000。

### 5. 定时调度

在 Web 控制台中创建定时任务，支持两种类型：

- **Bench 模式**：标准压测，固定 RPM
- **Burst 模式**：高并发冲击，多进程并行

配置示例 (`schedules.json`)：

```json
{
  "name": "每30分钟-16K RPM",
  "schedule_type": "bench",
  "interval_minutes": 30,
  "duration_seconds": 600,
  "rate": 16000,
  "clients": 200,
  "context_tokens": 1500,
  "max_tokens": 100,
  "base_endpoint": "https://YOUR-RESOURCE.openai.azure.com",
  "deployment": "gpt-4.1-nano",
  "enabled": true
}
```

## 指标说明

| 指标 | 说明 | 窗口类型 |
|------|------|----------|
| `rpm` | 每分钟成功请求数 (Requests Per Minute) | 滑动窗口 |
| `completed` | 已完成总请求数 | 累计 |
| `failures` | 失败请求数 | 累计 |
| `throttled` | 限流 (429) 次数 | 累计 |
| `ctx_tpm` | 每分钟上下文 Token 数 | 滑动窗口 |
| `gen_tpm` | 每分钟生成 Token 数 | 滑动窗口 |
| `ttft_avg` | 平均首 Token 延迟 (秒) | 滑动窗口 |
| `ttft_95th` | 95 分位首 Token 延迟 | 滑动窗口 |
| `e2e_avg` | 平均端到端延迟 (秒) | 滑动窗口 |
| `e2e_95th` | 95 分位端到端延迟 | 滑动窗口 |
| `util_avg` | 平均部署利用率 (%) | 滑动窗口 |
| `util_95th` | 95 分位部署利用率 | 滑动窗口 |

## Shape Profile（流量模型）

| Profile | 说明 | 上下文 Token | 最大输出 Token |
|---------|------|-------------|---------------|
| `balanced` | [默认] 上下文与生成均衡 | 500 | 500 |
| `context` | 侧重上下文（如聊天助手） | 2000 | 200 |
| `generation` | 侧重生成（如问答） | 500 | 1000 |
| `custom` | 自定义 (`--context-tokens` / `--max-tokens`) | 自定义 | 自定义 |

## Retry 策略

| 选项 | 说明 |
|------|------|
| `retry=none` | 限流请求立即放弃，重新发起新请求。衡量资源在满载情况下的吞吐上限 |
| `retry=exponential` | 指数退避重试（最大 60s），模拟无备用资源时用户等待的真实体验 |

## Token 计算

```bash
# 计算文本的 Token 数
python -m benchmark.bench tokenize --model gpt-4 "你的文本内容"

# 从 stdin 读取
cat mychat.json | python -m benchmark.bench tokenize --model gpt-4
```

## 架构

```
浏览器 (你的机器)           VM (本项目)
┌──────────────────────┐     ┌────────────────────────────┐
│  static/index.html   │ SSE │  backend.py (FastAPI)      │
│  (单页应用,           │◄───►│  /api/start  → 启动压测    │
│   Vanilla JS)        │     │  /api/stop   → 停止压测    │
│                      │     │  /api/metrics/stream (SSE) │
│  参数配置              │     │  /api/test-connection      │
│  启停按钮              │     │  /api/schedules (定时任务) │
│  实时指标              │     │             │              │
│  限流高亮              │     │  subprocess: benchmark CLI │
└──────────────────────┘     └────────────────────────────┘
```

- API Key **仅存在**后端进程内存中（通过环境变量 `OPENAI_API_KEY` 传递给子进程）
- 绝不写入磁盘、不回显到日志、不返回给浏览器
- 后端从 host + deployment name 拼接完整 URL，用户无需粘贴完整地址

## 安全限制

工具内置安全校验，防止滥用：

| 限制项 | 上限 |
|--------|------|
| Benchmark 并发客户端 | 500 |
| Benchmark 最低 RPM | 60 |
| Burst 单进程并发 | 3000 |
| Burst 最大进程数 | 8 |
| Burst 总并发 | 16000 |

## 致谢

本项目基于 Microsoft Azure 官方 [Benchmark 工具](https://github.com/Azure/azure-openai-benchmark) 开发。原始项目版权归 Microsoft 所有。

## License

本项目中原始 Benchmark 模块遵循 Microsoft 原始许可证。新增的 Web 控制台、Burst 工具及 CLI 包装以 MIT 许可证发布。

MIT © 2024
