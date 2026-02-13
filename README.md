# 🔍 Kafka Lag Monitor — AI Agent

An autonomous Kafka consumer-lag monitoring agent built with **CrewAI**. It uses a three-agent crew to **scan**, **diagnose**, and **remediate** consumer lag issues — then loops continuously to keep your cluster healthy.

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                  KafkaMonitorFlow                        │
│                 (autonomous loop)                        │
│                                                         │
│  ┌───────────┐    ┌────────────────┐    ┌────────────┐  │
│  │  Scanner   │───▶│ Diagnostician  │───▶│ Remediator │  │
│  │   Agent    │    │    Agent       │    │   Agent    │  │
│  └─────┬─────┘    └───────┬────────┘    └─────┬──────┘  │
│        │                  │                   │         │
│  ┌─────▼─────┐    ┌───────▼────────┐    ┌─────▼──────┐  │
│  │ lag_fetcher│    │ topic_inspector│    │ slack_alert│  │
│  │ list_groups│    │ lag_fetcher    │    └────────────┘  │
│  └───────────┘    └────────────────┘                    │
│                                                         │
│                    ▼ Kafka Cluster ▼                     │
└─────────────────────────────────────────────────────────┘
```

### Agent Roles

| Agent | Role | Tools |
|-------|------|-------|
| **Scanner** | Discovers consumer groups and collects per-partition lag | `kafka_list_consumer_groups`, `kafka_lag_fetcher` |
| **Diagnostician** | Analyses lag data + topic metadata to find root cause | `kafka_topic_inspector`, `kafka_lag_fetcher` |
| **Remediator** | Suggests fixes, sends Slack alerts based on severity | `slack_alert` |

## Quick Start

### 1. Prerequisites

- Python 3.11+
- Access to a Kafka cluster
- An LLM API key (OpenAI, Anthropic, or any LiteLLM-compatible provider)

### 2. Install

```bash
# Clone and enter the project
cd kafka-lag-monitor

# Install with pip (or uv)
pip install -e ".[dev]"
```

### 3. Configure

```bash
cp .env.example .env
# Edit .env with your Kafka and LLM settings
```

Key settings:
- `KAFKA_BOOTSTRAP_SERVERS` — your Kafka broker(s)
- `KAFKA_CONSUMER_GROUPS` — comma-separated groups to monitor (empty = all)
- `LLM_MODEL` — any LiteLLM model string (e.g. `openai/gpt-4o-mini`, `anthropic/claude-sonnet-4-20250514`, `ollama/llama3:70b`)
- `LAG_THRESHOLD` — lag count that triggers investigation
- `MONITOR_INTERVAL_SECONDS` — loop frequency
- `SLACK_WEBHOOK_URL` — for alerts

### 4. Run

```bash
# Autonomous loop (default)
kafka-lag-monitor

# Single pass (for testing)
kafka-lag-monitor --once
```

## Project Structure

```
kafka-lag-monitor/
├── pyproject.toml
├── .env.example
├── src/kafka_lag_monitor/
│   ├── main.py                        # CLI entry point
│   ├── config/
│   │   └── settings.py                # Pydantic settings from env
│   ├── tools/
│   │   ├── kafka_lag_fetcher.py       # Fetch per-partition lag
│   │   ├── kafka_list_groups.py       # List consumer groups
│   │   ├── kafka_topic_inspector.py   # Topic metadata & config
│   │   └── slack_alert.py             # Slack webhook alerting
│   ├── agents/
│   │   └── definitions.py             # 3 agent definitions
│   ├── crews/
│   │   └── monitoring_crew.py         # Crew with 3 tasks
│   └── flows/
│       └── monitor_flow.py            # Autonomous loop flow
└── tests/
```

## How It Works

Each iteration of the loop:

1. **Scanner Agent** enumerates consumer groups and fetches lag for every topic-partition
2. **Diagnostician Agent** checks which groups exceed the lag threshold, inspects topic metadata (ISR health, partition count, config overrides), and produces a root-cause analysis
3. **Remediator Agent** crafts actionable remediation steps and sends severity-appropriate Slack alerts (🟢 info / 🟡 warning / 🔴 critical)
4. The flow **sleeps** for the configured interval and repeats

## Switching LLM Providers

Because CrewAI uses LiteLLM under the hood, you can point to **any** provider by changing `LLM_MODEL` in `.env`:

```bash
# OpenAI
LLM_MODEL=openai/gpt-4o-mini

# Anthropic
LLM_MODEL=anthropic/claude-sonnet-4-20250514

# Local Ollama
LLM_MODEL=ollama/llama3:70b

# Azure OpenAI
LLM_MODEL=azure/gpt-4o-mini

# Google Gemini
LLM_MODEL=gemini/gemini-2.0-flash
```

## Extending

### Add a new tool

1. Create a new file in `src/kafka_lag_monitor/tools/`
2. Subclass `BaseTool` with an input schema and `_run()` method
3. Add it to the relevant agent in `agents/definitions.py`

### Add a new agent

1. Define a builder function in `agents/definitions.py`
2. Create a corresponding task in `crews/monitoring_crew.py`
3. Add both to the `Crew`

### Add PagerDuty / email alerting

Create a new tool similar to `slack_alert.py` and attach it to the Remediator agent.

## License

MIT
