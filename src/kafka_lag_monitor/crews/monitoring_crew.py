"""Crew definition that orchestrates the three-agent Kafka lag monitoring pipeline."""

from __future__ import annotations

from crewai import Crew, Process, Task

from kafka_lag_monitor.agents.definitions import (
    build_diagnostician_agent,
    build_remediator_agent,
    build_scanner_agent,
)
from kafka_lag_monitor.config.settings import settings


def build_monitoring_crew() -> Crew:
    """Build and return the Kafka lag monitoring crew."""

    scanner = build_scanner_agent()
    diagnostician = build_diagnostician_agent()
    remediator = build_remediator_agent()

    # ------------------------------------------------------------------
    # Determine which groups to scan
    # ------------------------------------------------------------------
    groups_clause = (
        f"the following consumer groups: {', '.join(settings.kafka.consumer_groups)}"
        if settings.kafka.consumer_groups
        else "ALL consumer groups on the cluster"
    )

    # ------------------------------------------------------------------
    # Task 1 — Scan
    # ------------------------------------------------------------------
    scan_task = Task(
        description=(
            f"Scan {groups_clause}.\n"
            "Steps:\n"
            "1. If no specific groups are configured, use the kafka_list_consumer_groups "
            "   tool to discover all groups.\n"
            "2. For each group, call kafka_lag_fetcher to collect per-partition lag.\n"
            "3. Return a consolidated JSON report of all groups and their lag metrics."
        ),
        expected_output=(
            "A JSON object keyed by consumer_group containing an array of "
            "{topic, partition, current_offset, log_end_offset, lag} per group."
        ),
        agent=scanner,
    )

    # ------------------------------------------------------------------
    # Task 2 — Diagnose
    # ------------------------------------------------------------------
    diagnose_task = Task(
        description=(
            "Analyse the lag report from the scanner.\n"
            f"The lag threshold is {settings.agent.lag_threshold} messages.\n"
            "Steps:\n"
            "1. Identify any partitions whose lag exceeds the threshold.\n"
            "2. For each problematic topic, use kafka_topic_inspector to check "
            "   partition count, ISR health, and config overrides.\n"
            "3. Determine the most likely root cause for each lagging group. "
            "   Consider: partition skew, under-replicated partitions, slow consumers, "
            "   producer bursts, consumer rebalancing, or misconfiguration.\n"
            "4. Return a structured diagnosis report."
        ),
        expected_output=(
            "A diagnosis report with sections per consumer group:\n"
            "- group_id\n"
            "- affected topics/partitions\n"
            "- max_lag observed\n"
            "- probable root cause\n"
            "- confidence level (high/medium/low)\n"
            "- supporting evidence"
        ),
        agent=diagnostician,
        context=[scan_task],
    )

    # ------------------------------------------------------------------
    # Task 3 — Remediate & Alert
    # ------------------------------------------------------------------
    remediate_task = Task(
        description=(
            "Based on the diagnosis, produce actionable remediation steps.\n"
            "Rules:\n"
            "1. If any group has lag > 5× threshold → send a CRITICAL Slack alert.\n"
            "2. If any group has lag > threshold → send a WARNING Slack alert.\n"
            "3. If everything is healthy → send an INFO Slack alert (optional daily summary).\n"
            "4. For each problem, suggest concrete remediation steps that the "
            "   on-call engineer can follow.\n"
            "5. Never suggest destructive actions (e.g. deleting topics) without "
            "   clearly marking them as DANGEROUS.\n"
            "6. Return the final monitoring report."
        ),
        expected_output=(
            "A final monitoring report containing:\n"
            "- overall_status: healthy | degraded | critical\n"
            "- alerts_sent: list of alerts sent\n"
            "- remediation_plan: per-group list of recommended actions\n"
            "- summary: one-paragraph human-readable summary"
        ),
        agent=remediator,
        context=[scan_task, diagnose_task],
    )

    # ------------------------------------------------------------------
    # Assemble crew
    # ------------------------------------------------------------------
    return Crew(
        agents=[scanner, diagnostician, remediator],
        tasks=[scan_task, diagnose_task, remediate_task],
        process=Process.sequential,
        verbose=True,
        memory=True,
    )
