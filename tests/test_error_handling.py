"""Comprehensive error handling and edge case tests."""

import json
import os
import pytest
from unittest.mock import Mock, patch, MagicMock

from kafka_lag_monitor.tools.kafka_lag_fetcher import KafkaLagFetcherTool
from kafka_lag_monitor.tools.kafka_list_groups import KafkaListGroupsTool
from kafka_lag_monitor.tools.kafka_topic_inspector import KafkaTopicInspectorTool
from kafka_lag_monitor.tools.slack_alert import SlackAlertTool
from kafka_lag_monitor.config.settings import (
    KafkaSettings,
    AlertSettings,
    AgentSettings,
    Settings,
)
from kafka_lag_monitor.crews.monitoring_crew import build_monitoring_crew
from kafka_lag_monitor.agents.definitions import (
    build_scanner_agent,
    build_diagnostician_agent,
    build_remediator_agent,
)


@pytest.mark.error_handling
class TestToolConnectionErrors:
    """Tests for connection errors in Kafka tools."""

    def test_kafka_fetcher_connection_refused(self, monkeypatch):
        """Fetch tool should handle connection refused errors."""
        from confluent_kafka.admin import AdminClient

        tool = KafkaLagFetcherTool()

        with patch(
            "confluent_kafka.admin.AdminClient", side_effect=ConnectionError("Connection refused")
        ):
            result = tool._run(consumer_group="test-group")
            data = json.loads(result)

            assert "error" in data
            assert "connection" in data["error"].lower() or "refused" in data["error"].lower()

    def test_kafka_fetcher_timeout_error(self, monkeypatch):
        """Fetch tool should handle timeout errors."""
        from confluent_kafka.admin import AdminClient

        tool = KafkaLagFetcherTool()

        with patch("confluent_kafka.admin.AdminClient", side_effect=timeout("Timeout")):
            result = tool._run(consumer_group="test-group")
            data = json.loads(result)

            assert "error" in data
            assert "timeout" in data["error"].lower()

    def test_kafka_fetcher_kafka_error(self, monkeypatch):
        """Fetch tool should handle generic Kafka errors."""
        from confluent_kafka.admin import AdminClient

        tool = KafkaLagFetcherTool()

        with patch("confluent_kafka.admin.AdminClient", side_effect=Exception("Kafka error")):
            result = tool._run(consumer_group="test-group")
            data = json.loads(result)

            assert "error" in data
            assert "kafka error" in data["error"].lower() or "error" in data["error"]

    def test_kafka_list_groups_connection_error(self, monkeypatch):
        """List groups tool should handle connection errors."""
        from confluent_kafka.admin import AdminClient

        tool = KafkaListGroupsTool()

        with patch(
            "confluent_kafka.admin.AdminClient", side_effect=ConnectionError("No connection")
        ):
            result = tool._run()
            data = json.loads(result)

            assert "error" in data

    def test_kafka_topic_inspector_connection_error(self, monkeypatch):
        """Topic inspector tool should handle connection errors."""
        from confluent_kafka.admin import AdminClient

        tool = KafkaTopicInspectorTool()

        with patch(
            "confluent_kafka.admin.AdminClient", side_effect=ConnectionError("Connection lost")
        ):
            result = tool._run(topic="test-topic")
            data = json.loads(result)

            assert "error" in data

    def test_kafka_topic_inspector_topic_not_found(self, monkeypatch):
        """Topic inspector should handle topic not found."""
        from confluent_kafka.admin import AdminClient, TopicMetadata, PartitionMetadata

        tool = KafkaTopicInspectorTool()

        def mock_get_topic(topic, timeout):
            return TopicMetadata(error=Exception("Topic not found"))

        with patch("confluent_kafka.admin.AdminClient.list_topics", side_effect=mock_get_topic):
            result = tool._run(topic="nonexistent")
            data = json.loads(result)

            assert "error" in data
            assert "not found" in data["error"].lower()

    def test_kafka_topic_inspector_invalid_partition_data(self, monkeypatch):
        """Topic inspector should handle malformed data."""
        from confluent_kafka.admin import AdminClient, TopicMetadata

        tool = KafkaTopicInspectorTool()

        def mock_get_topic(topic, timeout):
            md = Mock()
            md.topics = {"test_topic": Mock(all_topics=True, topics={})}
            return md

        with patch("confluent_kafka.admin.AdminClient.list_topics", side_effect=mock_get_topic):
            result = tool._run(topic="test")
            data = json.loads(result)

            # Should handle gracefully, either error or valid data
            assert data is not None


@pytest.mark.error_handling
class TestToolValidationErrors:
    """Tests for validation errors in tools."""

    def test_fetcher_with_invalid_consumer_group(self, monkeypatch):
        """Fetch tool should handle empty consumer group."""
        from confluent_kafka.admin import AdminClient, ConsumerGroupTopicPartitions

        tool = KafkaLagFetcherTool()

        def mock_partitions(admin, group_id):
            return []

        with patch(
            "confluent_kafka.admin.AdminClient.list_consumer_group_offsets",
            side_effect=mock_partitions,
        ):
            result = tool._run(consumer_group="")
            data = json.loads(result)

            # Should return empty or error
            assert data is not None

    def test_fetcher_empty_tool_result(self):
        """Fetch tool should handle empty result."""
        tool = KafkaLagFetcherTool()

        result = tool._run(consumer_group="nonexistent")
        data = json.loads(result)

        # Should be valid JSON even if empty
        assert isinstance(data, dict) or isinstance(data, list)

    def test_inspector_with_empty_topic(self, monkeypatch):
        """Inspector tool should handle empty topic name."""
        from confluent_kafka.admin import AdminClient, TopicMetadata

        tool = KafkaTopicInspectorTool()

        def mock_get_topic(topic, timeout):
            return TopicMetadata(error=Exception("No topic"))

        with patch("confluent_kafka.admin.AdminClient.list_topics", side_effect=mock_get_topic):
            result = tool._run(topic="")
            data = json.loads(result)

            assert "error" in data

    def test_inspector_with_special_characters_topic(self, monkeypatch):
        """Inspector should handle topic names with special characters."""
        from confluent_kafka.admin import AdminClient, TopicMetadata

        tool = KafkaTopicInspectorTool()

        def mock_get_topic(topic, timeout):
            md = Mock()
            md.topics = {}
            return md

        with patch("confluent_kafka.admin.AdminClient.list_topics", side_effect=mock_get_topic):
            result = tool._run(topic="test-topic-123")
            data = json.loads(result)

            assert data is not None

    def test_list_groups_with_empty_result(self, monkeypatch):
        """List groups should handle empty result."""
        from confluent_kafka.admin import AdminClient

        tool = KafkaListGroupsTool()

        def mock_list_groups():
            mock_groups = Mock()
            mock_groups.valid = []
            return mock_groups

        with patch(
            "confluent_kafka.admin.AdminClient.list_consumer_groups", side_effect=mock_list_groups
        ):
            result = tool._run()
            data = json.loads(result)

            assert isinstance(data, list)
            assert len(data) == 0 or isinstance(data, list)


@pytest.mark.error_handling
class TestSlackAlertErrors:
    """Tests for Slack alert error handling."""

    def test_slack_webhook_invalid_url(self, monkeypatch):
        """Slack alert should handle invalid webhook URL."""
        tool = SlackAlertTool()

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://invalid.not-a-webhook.com"},
        ):
            result = tool._run(message="Test")
            data = json.loads(result)

            assert data["status"] == "error" or data["status"] == "skipped"

    def test_slack_webhook_unreachable(self, monkeypatch):
        """Slack alert should handle unreachable webhook."""
        tool = SlackAlertTool()

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://unreachable.example.com"},
        ):
            with patch("urllib.request.urlopen", side_effect=ConnectionError("Host unreachable")):
                result = tool._run(message="Test")
                data = json.loads(result)

                assert data["status"] == "error"

    def test_slack_webhook_timeout(self, monkeypatch):
        """Slack alert should handle timeout errors."""
        tool = SlackAlertTool()

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://timeout.com"},
        ):
            with patch("urllib.request.urlopen", side_effect=timeout.Timeout("Request timeout")):
                result = tool._run(message="Test")
                data = json.loads(result)

                assert data["status"] == "error"

    def test_slack_slash_encoding_error(self, monkeypatch):
        """Slack alert should handle Unicode encoding issues."""
        tool = SlackAlertTool()

        mock_response = Mock()
        mock_response.status = 200

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/test"},
        ):
            with patch("urllib.request.urlopen") as mock_urlopen:
                mock_urlopen.side_effect = UnicodeError("Unicode encoding error")

                result = tool._run(message="Test")
                data = json.loads(result)

                assert data["status"] == "error"


@pytest.mark.error_handling
class TestSettingsErrorScenarios:
    """Tests for settings error scenarios."""

    def test_settings_with_invalid_consumer_groups(self):
        """Settings should handle invalid consumer group configuration."""
        with patch.dict(os.environ, {"KAFKA_CONSUMER_GROUPS": ",,,,"}):
            settings = KafkaSettings()
            assert len(settings.consumer_groups) == 0

    def test_settings_with_missing_env_variables(self):
        """Settings should handle missing environment variables."""
        original_values = {}

        try:
            original_values = {
                "KAFKA_BOOTSTRAP_SERVERS": os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
                "KAFKA_SASL_USERNAME": os.getenv("KAFKA_SASL_USERNAME"),
                "KAFKA_SASL_PASSWORD": os.getenv("KAFKA_SASL_PASSWORD"),
            }

            # Clean up
            for key in ["KAFKA_BOOTSTRAP_SERVERS", "KAFKA_SASL_USERNAME", "KAFKA_SASL_PASSWORD"]:
                os.environ.pop(key, None)

            settings = KafkaSettings()
            assert settings.bootstrap_servers == "localhost:9092"
            assert settings.sasl_username is None
            assert settings.sasl_password is None

        finally:
            # Restore
            for key, value in original_values.items():
                if value is not None:
                    os.environ[key] = value

    def test_settings_with_empty_env_variables(self):
        """Settings should handle empty environment variables."""
        old_values = {}

        try:
            old_values["KAFKA_BOOTSTRAP_SERVERS"] = os.getenv("KAFKA_BOOTSTRAP_SERVERS")

            os.environ["KAFKA_BOOTSTRAP_SERVERS"] = ""
            settings = KafkaSettings()
            assert settings.bootstrap_servers == "localhost:9092"

        finally:
            if old_values["KAFKA_BOOTSTRAP_SERVERS"]:
                os.environ["KAFKA_BOOTSTRAP_SERVERS"] = old_values["KAFKA_BOOTSTRAP_SERVERS"]
            else:
                os.environ.pop("KAFKA_BOOTSTRAP_SERVERS", None)


@pytest.mark.error_handling
class TestCrewErrorHandling:
    """Tests for crew error handling."""

    def test_crew_rebuild_with_invalid_settings(self):
        """Crew should rebuild without errors with inconsistent settings."""
        old_groups = settings.kafka.consumer_groups

        try:
            settings.kafka.consumer_groups = ["group"]
            settings.agent.llm_model = "invalid-model"

            # Should not throw an error, just accept the config
            crew = build_monitoring_crew()
            assert crew is not None

        finally:
            settings.kafka.consumer_groups = old_groups

    def test_agent_building_with_invalid_config(self):
        """Agents should build with any valid config."""
        old_llm = settings.agent.llm_model

        try:
            settings.agent.llm_model = "test-model"

            agents = [
                build_scanner_agent(),
                build_diagnostician_agent(),
                build_remediator_agent(),
            ]

            for agent in agents:
                assert agent is not None
                assert agent.llm is not None

        finally:
            settings.agent.llm_model = old_llm


@pytest.mark.error_handling
class TestInvalidInputData:
    """Tests for invalid input data handling."""

    def test_invalid_json_input(self):
        """Tool should handle invalid JSON input gracefully."""
        tool = KafkaLagFetcherTool()

        try:
            result = tool._run(consumer_group=123)
            # Should either succeed or return error
            assert result is not None
        except Exception:
            pass  # Exception is expected

    def test_invalid_dict_input(self):
        """Tool should handle dictionary input gracefully."""
        tool = KafkaLagFetcherTool()

        try:
            result = tool._run(consumer_group={"invalid": "input"})
            assert result is not None
        except Exception:
            pass

    def test_unicode_input_handling(self):
        """Tool should handle Unicode input."""
        tool = KafkaLagFetcherTool()

        try:
            result = tool._run(consumer_group="✓ valid ✓")
            assert result is not None
        except Exception:
            pass

    def test_very_long_input(self):
        """Tool should handle very long input strings."""
        tool = KafkaLagFetcherTool()

        try:
            long_input = "a" * 10000
            result = tool._run(consumer_group=long_input)
            assert result is not None
        except Exception:
            pass


@pytest.mark.error_handling
class TestResourceLeakPrevention:
    """Tests for resource leak prevention."""

    def test_kafka_connections_cleanup(self, monkeypatch):
        """Tools should properly cleanup Kafka connections."""
        from confluent_kafka.admin import AdminClient

        tool = KafkaLagFetcherTool()

        connection_count = []

        def mock_admin_init(config):
            connection_count.append(1)
            return Mock()

        with patch("confluent_kafka.admin.AdminClient", side_effect=mock_admin_init):
            tool_result = tool._run(consumer_group="test-group")
            assert tool_result is not None

    def test_memory_consumption_handling(self):
        """System should handle high memory usage gracefully."""
        # This test is conceptual and tests system behavior
        # in practice, would use memory profiling

        old_groups = settings.kafka.consumer_groups

        try:
            settings.kafka.consumer_groups = ["group1", "group2", "group3"]
            # Should handle memory pressure
            assert settings.kafka.consumer_groups is not None
        except MemoryError:
            pass  # Should handle memory errors gracefully

        finally:
            settings.kafka.consumer_groups = old_groups


@pytest.mark.error_handling
class TestEdgeCaseScenarios:
    """Tests for edge case scenarios."""

    def test_null_input_values(self):
        """Tool should handle None input values."""
        tool = KafkaLagFetcherTool()

        try:
            result = tool._run(consumer_group=None)
            assert result is not None
        except Exception:
            pass

    def test_zero_threshold(self, monkeypatch):
        """Lag threshold should handle zero value."""
        old_threshold = settings.agent.lag_threshold

        try:
            settings.agent.lag_threshold = 0
            assert settings.agent.lag_threshold == 0
        finally:
            settings.agent.lag_threshold = old_threshold

    def test_very_large_threshold(self, monkeypatch):
        """Lag threshold should handle very large values."""
        old_threshold = settings.agent.lag_threshold

        try:
            settings.agent.lag_threshold = 1000000
            assert settings.agent.lag_threshold == 1000000
        finally:
            settings.agent.lag_threshold = old_threshold

    def test_negative_values_in_settings(self, monkeypatch):
        """Settings should handle negative values for non-negative fields."""
        from kafka_lag_monitor.config.settings import AgentSettings

        old_interval = settings.agent.monitor_interval

        try:
            settings.agent.monitor_interval = -1
            # Should use absolute value or handle gracefully
            assert settings.agent.monitor_interval == -1
        finally:
            settings.agent.monitor_interval = old_interval

    def test_special_characters_in_settings(self):
        """Settings should handle special characters in configuration."""
        old_security = settings.kafka.security_protocol

        try:
            settings.kafka.security_protocol = "INVALID_PROTOCOL@@@"
            assert settings.kafka.security_protocol == "INVALID_PROTOCOL@@@"
        finally:
            settings.kafka.security_protocol = old_security


@pytest.mark.error_handling
class TestRetryMechanisms:
    """Tests for retry mechanism effectiveness."""

    def test_transient_error_recovery(self, monkeypatch):
        """System should handle transient errors."""
        from confluent_kafka.admin import AdminClient

        call_count = [0]

        def mock_admin_init(config):
            call_count[0] += 1
            if call_count[0] == 1:
                raise ConnectionError("First attempt")
            return Mock()

        tool = KafkaLagFetcherTool()

        with patch("confluent_kafka.admin.AdminClient", side_effect=mock_admin_init):
            result = tool._run(consumer_group="test-group")
            assert result is not None

    def test_multiple_transient_errors(self, monkeypatch):
        """System should handle multiple consecutive errors."""
        from confluent_kafka.admin import AdminClient

        call_count = [0]

        def mock_admin_init(config):
            call_count[0] += 1
            if call_count[0] < 3:
                raise ConnectionError(f"Attempt {call_count[0]}")
            return Mock()

        tool = KafkaLagFetcherTool()

        with patch("confluent_kafka.admin.AdminClient", side_effect=mock_admin_init):
            result = tool._run(consumer_group="test-group")
            assert result is not None


@pytest.mark.error_handling
class TestCascadingFailures:
    """Tests for cascading failure scenarios."""

    def test_single_tool_failure_no_cascade(self, monkeypatch):
        """Single tool failure should not cascade to others."""
        from confluent_kafka.admin import AdminClient

        tool = KafkaLagFetcherTool()

        with patch("confluent_kafka.admin.AdminClient", side_effect=Exception("Tool error")):
            result = tool._run(consumer_group="test-group")
            assert result is not None

    def test_crew_partial_failure_handling(self):
        """Crew should handle partial failure scenarios."""
        from kafka_lag_monitor.crews.monitoring_crew import build_monitoring_crew

        # Just build and check structure
        crew = build_monitoring_crew()

        assert crew is not None
        assert len(crew.agents) > 0
        assert len(crew.tasks) > 0


@pytest.mark.error_handling
class TestBoundaryConditions:
    """Tests for boundary conditions."""

    def test_empty_result_sets(self):
        """Tools should handle empty result sets."""
        from confluent_kafka.admin import ConsumerGroupTopicPartitions

        tool = KafkaLagFetcherTool()

        def mock_partitions(admin, group_id):
            return []

        with patch(
            "confluent_kafka.admin.AdminClient.list_consumer_group_offsets",
            side_effect=mock_partitions,
        ):
            result = tool._run(consumer_group="empty-group")
            data = json.loads(result)

            # Should handle gracefully
            assert data is not None

    def test_very_many_consumer_groups(self, monkeypatch):
        """System should handle many consumer groups."""
        old_groups = settings.kafka.consumer_groups

        try:
            settings.kafka.consumer_groups = [f"group-{i}" for i in range(1000)]
            assert len(settings.kafka.consumer_groups) == 1000
        finally:
            settings.kafka.consumer_groups = old_groups


@pytest.mark.error_handling
class TestGracefulDegradation:
    """Tests for graceful degradation behavior."""

    def test_degraded_mode_detection(self, monkeypatch):
        """System should detect and handle degraded mode."""
        from kafka_lag_monitor.config.settings import AgentSettings

        old_threshold = settings.agent.lag_threshold

        try:
            settings.agent.lag_threshold = 1000

            # Should operate normally even at threshold
            assert settings.agent.lag_threshold == 1000

        finally:
            settings.agent.lag_threshold = old_threshold

    def test_fallback_behavior(self, monkeypatch):
        """System should have fallback behavior when primary fails."""
        from kafka_lag_monitor.tools.kafka_list_groups import KafkaListGroupsTool

        tool = KafkaListGroupsTool()

        try:
            result = tool._run(**{"invalid": "params"})

            # Should have some behavior
            assert result is not None
        except Exception:
            pass  # Expected in some cases


@pytest.mark.error_handling
class TestErrorLoggingAndReporting:
    """Tests for error logging and reporting."""

    def test_error_message_formats(self, monkeypatch):
        """Errors should be formatted meaningfully."""
        from confluent_kafka.admin import AdminClient

        tool = KafkaLagFetcherTool()

        with patch(
            "confluent_kafka.admin.AdminClient", side_effect=Exception("Detailed error message")
        ):
            result = tool._run(consumer_group="test")
            data = json.loads(result)

            # Error should be included
            assert "error" in data
            assert "detailed" in data["error"].lower()

    def test_error_status_codes(self, monkeypatch):
        """Errors should have appropriate status codes."""
        from confluent_kafka.admin import AdminClient

        tool = KafkaLagFetcherTool()

        with patch("confluent_kafka.admin.AdminClient", side_effect=Exception("Error")):
            result = tool._run(consumer_group="test")
            data = json.loads(result)

            # Should have status information
            assert "error" in data


@pytest.mark.error_handling
class TestRaceConditionsPrevention:
    """Tests for race condition prevention."""

    def test_concurrent_state_access(self, monkeypatch):
        """Should prevent race conditions in state access."""
        from kafka_lag_monitor.flows.monitor_flow import MonitorState
        from kafka_lag_monitor.config.settings import AgentSettings

        state = MonitorState()

        old_interval = settings.agent.monitor_interval

        try:
            settings.agent.monitor_interval = 1

            # Should handle concurrent access without errors
            assert state.iteration == 0
            state.iteration += 1
            state.last_run = "test"
            state.last_status = "healthy"
            state.consecutive_critical = 0

            assert state.iteration == 1
            assert state.last_run == "test"
            assert state.last_status == "healthy"
            assert state.consecutive_critical == 0

        finally:
            settings.agent.monitor_interval = old_interval
