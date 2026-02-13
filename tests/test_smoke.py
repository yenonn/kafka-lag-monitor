"""Smoke tests for tool instantiation and config loading."""

import os
import pytest


def test_settings_load():
    """Settings should load with defaults when no .env is present."""
    from kafka_lag_monitor.config.settings import Settings
    s = Settings()
    assert s.kafka.bootstrap_servers == os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    assert s.agent.lag_threshold > 0


def test_tool_instantiation():
    """All custom tools should instantiate without errors."""
    from kafka_lag_monitor.tools.kafka_lag_fetcher import KafkaLagFetcherTool
    from kafka_lag_monitor.tools.kafka_list_groups import KafkaListGroupsTool
    from kafka_lag_monitor.tools.kafka_topic_inspector import KafkaTopicInspectorTool
    from kafka_lag_monitor.tools.slack_alert import SlackAlertTool

    assert KafkaLagFetcherTool().name == "kafka_lag_fetcher"
    assert KafkaListGroupsTool().name == "kafka_list_consumer_groups"
    assert KafkaTopicInspectorTool().name == "kafka_topic_inspector"
    assert SlackAlertTool().name == "slack_alert"


def test_slack_tool_skips_without_webhook():
    """Slack tool should return 'skipped' when no webhook is configured."""
    os.environ.pop("SLACK_WEBHOOK_URL", None)
    from kafka_lag_monitor.tools.slack_alert import SlackAlertTool
    import json

    result = SlackAlertTool()._run(message="test", severity="info")
    data = json.loads(result)
    assert data["status"] == "skipped"


def test_crew_builds():
    """The monitoring crew should build without errors."""
    from kafka_lag_monitor.crews.monitoring_crew import build_monitoring_crew
    crew = build_monitoring_crew()
    assert len(crew.agents) == 3
    assert len(crew.tasks) == 3
