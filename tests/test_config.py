"""Unit tests for config/settings module."""

import os
import pytest

from kafka_lag_monitor.config.settings import (
    AlertSettings,
    AgentSettings,
    KafkaSettings,
    Settings,
)


class TestKafkaSettings:
    """Tests for KafkaSettings."""

    def test_defaults(self):
        """Settings should have sensible defaults."""
        s = KafkaSettings()
        assert s.bootstrap_servers == "localhost:9092"
        assert s.security_protocol == "PLAINTEXT"
        assert s.sasl_mechanism is None
        assert s.sasl_username is None
        assert s.sasl_password is None
        assert len(s.consumer_groups) == 0

    def test_from_env(self):
        """Settings should load from environment."""
        os.environ["KAFKA_BOOTSTRAP_SERVERS"] = "kafka-broker:9092"
        os.environ["KAFKA_SECURITY_PROTOCOL"] = "SASL_SSL"
        os.environ["KAFKA_SASL_MECHANISM"] = "PLAIN"
        os.environ["KAFKA_SASL_USERNAME"] = "user"
        os.environ["KAFKA_SASL_PASSWORD"] = "pass"
        os.environ["KAFKA_CONSUMER_GROUPS"] = "group1, group2"

        s = KafkaSettings()
        assert s.bootstrap_servers == "kafka-broker:9092"
        assert s.security_protocol == "SASL_SSL"
        assert s.sasl_mechanism == "PLAIN"
        assert s.sasl_username == "user"
        assert s.sasl_password == "pass"
        assert s.consumer_groups == ["group1", "group2"]

    def test_clear_env(self):
        """Environment variables should not persist."""
        os.environ["KAFKA_BOOTSTRAP_SERVERS"] = "new:port"
        s = KafkaSettings()
        assert s.bootstrap_servers == "new:port"
        del os.environ["KAFKA_BOOTSTRAP_SERVERS"]


class TestAlertSettings:
    """Tests for AlertSettings."""

    def test_defaults(self):
        """Alert settings should have None by default."""
        s = AlertSettings()
        assert s.slack_webhook_url is None
        assert s.pagerduty_api_key is None

    def test_from_env(self):
        """Alert settings should load from environment."""
        os.environ["SLACK_WEBHOOK_URL"] = "https://hooks.slack.com/test"
        os.environ["PAGERDUTY_API_KEY"] = "123456"

        s = AlertSettings()
        assert s.slack_webhook_url == "https://hooks.slack.com/test"
        assert s.pagerduty_api_key == "123456"

    def test_clear_env(self):
        """Environment variables should not persist."""
        os.environ["SLACK_WEBHOOK_URL"] = "test"
        s = AlertSettings()
        assert s.slack_webhook_url == "test"
        del os.environ["SLACK_WEBHOOK_URL"]


class TestAgentSettings:
    """Tests for AgentSettings."""

    def test_defaults(self):
        """Agent settings should have sensible defaults."""
        s = AgentSettings()
        assert s.monitor_interval == 60
        assert s.lag_threshold == 1000
        assert s.llm_model == "openai/gpt-4o-mini"

    def test_from_env(self):
        """Agent settings should load from environment."""
        os.environ["MONITOR_INTERVAL_SECONDS"] = "30"
        os.environ["LAG_THRESHOLD"] = "500"
        os.environ["LLM_MODEL"] = "openai/gpt-4"

        s = AgentSettings()
        assert s.monitor_interval == 30
        assert s.lag_threshold == 500
        assert s.llm_model == "openai/gpt-4"

    def test_clear_env(self):
        """Environment variables should not persist."""
        os.environ["MONITOR_INTERVAL_SECONDS"] = "40"
        s = AgentSettings()
        assert s.monitor_interval == 40
        del os.environ["MONITOR_INTERVAL_SECONDS"]


class TestSettings:
    """Tests for Settings class."""

    def test_defaults(self):
        """Settings should have all nested settings with defaults."""
        s = Settings()
        assert isinstance(s.kafka, KafkaSettings)
        assert isinstance(s.alert, AlertSettings)
        assert isinstance(s.agent, AgentSettings)

        # Check defaults
        assert s.kafka.bootstrap_servers == "localhost:9092"
        assert s.agent.lag_threshold > 0

    def test_all_settings(self):
        """Settings should contain all three subsystems."""
        s = Settings()
        assert s.kafka is not None
        assert s.alert is not None
        assert s.agent is not None

    def test_settings_reuse(self):
        """Settings instance should be reused for attribute access."""
        s1 = Settings()
        s2 = Settings()
        # Settings is a singleton pattern
        assert s1 is s2

    def test_nested_settings_creation(self):
        """Each subsystem should create its own instance when needed."""
        kafka = KafkaSettings()
        alert = AlertSettings()
        agent = AgentSettings()

        assert isinstance(kafka, KafkaSettings)
        assert isinstance(alert, AlertSettings)
        assert isinstance(agent, AgentSettings)
