"""Agent definitions for the Kafka lag monitoring crew."""

from __future__ import annotations

from crewai import Agent, LLM

from kafka_lag_monitor.config.settings import settings
from kafka_lag_monitor.tools.kafka_lag_fetcher import KafkaLagFetcherTool
from kafka_lag_monitor.tools.kafka_list_groups import KafkaListGroupsTool
from kafka_lag_monitor.tools.kafka_topic_inspector import KafkaTopicInspectorTool
from kafka_lag_monitor.tools.slack_alert import SlackAlertTool


def _llm() -> LLM:
    return LLM(model=settings.agent.llm_model, temperature=0.2)


# ---------------------------------------------------------------------------
# 1. Scanner Agent – discovers groups & collects lag metrics
# ---------------------------------------------------------------------------
def build_scanner_agent() -> Agent:
    return Agent(
        role="Kafka Lag Scanner",
        goal=(
            "Discover all consumer groups (or the configured subset) and collect "
            "per-partition lag metrics for each group."
        ),
        backstory=(
            "You are a meticulous SRE bot that periodically scans a Kafka cluster "
            "to gather consumer lag data. You know how to enumerate consumer groups "
            "and fetch their current lag from every topic-partition."
        ),
        tools=[KafkaListGroupsTool(), KafkaLagFetcherTool()],
        llm=_llm(),
        verbose=True,
        allow_delegation=False,
    )


# ---------------------------------------------------------------------------
# 2. Diagnostician Agent – analyses lag and determines root cause
# ---------------------------------------------------------------------------
def build_diagnostician_agent() -> Agent:
    return Agent(
        role="Lag Diagnostician",
        goal=(
            "Analyse the lag data and topic metadata to determine the root cause "
            "of consumer lag spikes. Consider partition skew, under-replicated "
            "partitions, slow consumers, producer bursts, and configuration issues."
        ),
        backstory=(
            "You are a senior Kafka engineer with deep expertise in diagnosing "
            "consumer lag issues. You think systematically: is it a producer spike, "
            "a slow consumer, partition imbalance, a rebalancing storm, or a config "
            "problem (e.g. max.poll.records too low, session.timeout too short)?"
        ),
        tools=[KafkaTopicInspectorTool(), KafkaLagFetcherTool()],
        llm=_llm(),
        verbose=True,
        allow_delegation=False,
    )


# ---------------------------------------------------------------------------
# 3. Remediator Agent – suggests/executes fixes and sends alerts
# ---------------------------------------------------------------------------
def build_remediator_agent() -> Agent:
    return Agent(
        role="Lag Remediator",
        goal=(
            "Based on the diagnosis, suggest concrete remediation steps. "
            "If the lag exceeds critical thresholds, send an alert via Slack. "
            "Always prioritise safe, reversible actions."
        ),
        backstory=(
            "You are a pragmatic platform engineer. You know that most Kafka lag "
            "issues resolve with: scaling consumers, adjusting configs, or fixing "
            "upstream producer issues. You always alert the on-call team before "
            "attempting any destructive action. You send clear, actionable alerts."
        ),
        tools=[SlackAlertTool()],
        llm=_llm(),
        verbose=True,
        allow_delegation=False,
    )
