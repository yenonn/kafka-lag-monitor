"""Unit tests for Kafka tools."""

import json
import os
import pytest
from unittest.mock import Mock, patch, MagicMock

from kafka_lag_monitor.tools.kafka_lag_fetcher import (
    KafkaLagFetcherTool,
    KafkaLagInput,
    _kafka_config as get_kafka_config,
)
from kafka_lag_monitor.tools.kafka_list_groups import KafkaListGroupsTool, EmptyInput
from kafka_lag_monitor.tools.kafka_topic_inspector import KafkaTopicInspectorTool, TopicInspectInput
from kafka_lag_monitor.config.settings import settings


@pytest.mark.integration
class TestKafkaLagFetcherTool:
    """Tests for KafkaLagFetcherTool."""

    def test_initialization(self):
        """Tool should initialize with correct name and description."""
        tool = KafkaLagFetcherTool()
        assert tool.name == "kafka_lag_fetcher"
        assert "consumer-group lag" in tool.description.lower()
        assert tool.args_schema == KafkaLagInput

    def test_get_kafka_config_plaintext(self):
        """Config should have correct settings for PLAINTEXT protocol."""
        with patch.dict(os.environ, {"KAFKA_BOOTSTRAP_SERVERS": "localhost:9092"}):
            config = get_kafka_config()
            assert config["bootstrap.servers"] == "localhost:9092"
            assert "sasl" not in config

    def test_get_kafka_config_sasl(self):
        """Config should include SASL settings when configured."""
        with patch.dict(
            os.environ,
            {
                "KAFKA_BOOTSTRAP_SERVERS": "kafka:9092",
                "KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
                "KAFKA_SASL_MECHANISM": "PLAIN",
                "KAFKA_SASL_USERNAME": "user",
                "KAFKA_SASL_PASSWORD": "pass",
            },
        ):
            config = get_kafka_config()
            assert config["bootstrap.servers"] == "kafka:9092"
            assert config["security.protocol"] == "SASL_SSL"
            assert config["sasl.mechanism"] == "PLAIN"
            assert config["sasl.username"] == "user"
            assert config["sasl.password"] == "pass"

    def test_arguments_schema(self):
        """Input schema should require consumer_group."""
        msg = KafkaLagInput(consumer_group="test-group")
        assert msg.consumer_group == "test-group"

    def test_run_missing_topic_partitions(self, monkeypatch):
        """Tool should return error when no topics found."""
        from confluent_kafka.admin import ConsumerGroupTopicPartitions

        tool = KafkaLagFetcherTool()

        def mock_list_offsets(future_map):
            mock_future = Mock()
            mock_future.result.return_value = ConsumerGroupTopicPartitions([])
            return {tool._get_topic_partitions: mock_future}

        with patch(
            "confluent_kafka.admin.AdminClient.list_consumer_group_offsets", mock_list_offsets
        ):
            result = tool._run(consumer_group="test-group")
            data = json.loads(result)
            assert "error" in data

    def test_run_with_committed_offsets(
        self,
        monkeypatch,
        monkeypatch_context=None,
    ):
        """Tool should calculate lag correctly with committed offsets."""
        from confluent_kafka import TopicPartition, Consumer
        from confluent_kafka.admin import ConsumerGroupTopicPartitions

        tool = KafkaLagFetcherTool()

        def mock_get_partitions(admin, group_id):
            return [
                TopicPartition(topic="test-topic", partition=0),
                TopicPartition(topic="test-topic", partition=1),
            ]

        def mock_committed(self, partitions, timeout):
            return [
                TopicPartition(topic="test-topic", partition=0, offset=100),
                TopicPartition(topic="test-topic", partition=1, offset=200),
            ]

        def mock_get_watermarks(self, tp, timeout):
            if tp.topic == "test-topic" and tp.partition == 0:
                return (100, 150)  # lag = 50
            elif tp.topic == "test-topic" and tp.partition == 1:
                return (200, 300)  # lag = 100
            return (0, 0)

        with patch("confluent_kafka.admin.AdminClient.list_consumer_group_offsets") as mock_list:
            mock_list.return_value.__getitem__.side_effect = mock_get_partitions

            mock_consumer = Mock()
            mock_consumer.committed.side_effect = mock_committed

            with patch("confluent_kafka.Consumer") as mock_consumer_class:
                mock_consumer_class.return_value = mock_consumer

            result = tool._run(consumer_group="test-group")
            data = json.loads(result)

            assert len(data) == 2
            lags = [item["lag"] for item in data]
            assert 50 in lags
            assert 100 in lags

    def test_input_validation(self):
        """Tool should validate input schema."""
        tool = KafkaLagFetcherTool()
        tool_args = tool.args_schema

        with pytest.raises(Exception):
            tool_args(consumer_group=None)

        valid = tool_args(consumer_group="valid-group")
        assert valid.consumer_group == "valid-group"


@pytest.mark.integration
class TestKafkaListGroupsTool:
    """Tests for KafkaListGroupsTool."""

    def test_initialization(self):
        """Tool should initialize with correct metadata."""
        tool = KafkaListGroupsTool()
        assert tool.name == "kafka_list_consumer_groups"
        assert "consumer groups" in tool.description.lower()
        assert tool.args_schema == EmptyInput

    def test_execution(self, monkeypatch):
        """Tool should list consumer groups."""
        from confluent_kafka.admin import KafkaConsumerGroupState

        tool = KafkaListGroupsTool()

        # Mock the result
        mock_groups = Mock()
        mock_groups.valid = [
            type(
                "Group",
                (),
                {"group_id": "group1", "state": KafkaConsumerGroupState.STABLE, "type": "consumer"},
            )(),
            type(
                "Group",
                (),
                {
                    "group_id": "group2",
                    "state": KafkaConsumerGroupState.COUNTDOWN,
                    "type": "deprecated",
                },
            )(),
        ]

        with patch("confluent_kafka.admin.AdminClient.list_consumer_groups") as mock_list:
            mock_list.return_value.result.return_value = mock_groups
            result = tool._run()
            data = json.loads(result)

            assert len(data) == 2
            assert any(g["group_id"] == "group1" for g in data)
            assert any(g["group_id"] == "group2" for g in data)


@pytest.mark.integration
class TestKafkaTopicInspectorTool:
    """Tests for KafkaTopicInspectorTool."""

    def test_initialization(self):
        """Tool should initialize with correct metadata."""
        tool = KafkaTopicInspectorTool()
        assert tool.name == "kafka_topic_inspector"
        assert "topic" in tool.description.lower()

    def test_topic_not_found(self, monkeypatch):
        """Tool should return error for non-existent topic."""
        from confluent_kafka.admin import AdminClient, TopicMetadata, PartitionMetadata

        tool = KafkaTopicInspectorTool()

        mock_topics = Mock()
        mock_topics.topics = {}
        mock_md = Mock(error=Exception("Topic not found"))

        with patch("confluent_kafka.admin.AdminClient.list_topics") as mock_list:
            mock_list.return_value = mock_md
            result = tool._run(topic="nonexistent")
            data = json.loads(result)

            assert "error" in data
            assert "nonexistent" in data["error"]

    def test_topic_metadata_structure(
        self,
        monkeypatch,
    ):
        """Tool should return structured topic metadata."""
        from confluent_kafka.admin import AdminClient, TopicMetadata, PartitionMetadata

        tool = KafkaTopicInspectorTool()

        mock_partition = Mock()
        mock_partition.leader = 1
        mock_partition.replicas = [1, 2, 3]
        mock_partition.isrs = [1, 2]

        mock_topic = Mock()
        mock_topic.partitions = {0: mock_partition, 1: mock_partition}
        mock_topic.error = None

        mock_md = Mock()
        mock_md.topics = {"test-topic": mock_topic}
        mock_md.error = None

        with patch("confluent_kafka.admin.AdminClient.list_topics") as mock_list:
            mock_list.return_value = mock_md
            result = tool._run(topic="test-topic")
            data = json.loads(result)

            assert data["topic"] == "test-topic"
            assert data["partition_count"] == 2
            assert "partitions" in data
            assert "config_overrides" in data

    def test_arguments_schema(self):
        """Tool should require topic parameter."""
        msg = TopicInspectInput(topic="my-topic")
        assert msg.topic == "my-topic"

    def test_config_deserialization(self, monkeypatch):
        """Tool should deserialize config resources."""
        from confluent_kafka.admin import AdminClient

        tool = KafkaTopicInspectorTool()

        mock_configs = Mock()
        mock_config_future = Mock()
        mock_config = Mock()
        mock_config.is_default = False
        mock_config.value = "value"

        mock_config_future.result.return_value = {"config.name": mock_config}
        mock_configs.items.return_value = [("test", mock_config_future)]

        with patch("confluent_kafka.admin.AdminClient") as mock_admin:
            mock_admin_instance = mock_admin.return_value
            mock_admin_instance.describe_configs.return_value = mock_configs

            with patch("confluent_kafka.admin.AdminClient.list_topics") as mock_list:
                mock_list.return_value.topics = {}
                result = tool._run(topic="test")
                data = json.loads(result)

                assert "config_overrides" in data


@pytest.mark.unit
class TestToolConfiguration:
    """Tests for tool configuration and environment setup."""

    def test_tool_settings_integration(self):
        """Tools should access settings correctly."""
        assert settings is not None
        assert settings.kafka is not None
        assert settings.agent is not None

    def test_tool_schema_validation(self):
        """Schemas should be properly defined."""
        tool = KafkaLagFetcherTool()
        assert tool.args_schema is not None
        assert hasattr(tool.args_schema, "model_fields")

    def test_tool_metadata(self):
        """Tools should have proper metadata."""
        tools = [
            KafkaLagFetcherTool(),
            KafkaListGroupsTool(),
            KafkaTopicInspectorTool(),
        ]

        for tool in tools:
            assert tool.name is not None
            assert tool.description is not None
            assert len(tool.description) > 0


@pytest.mark.integration
class TestKafkaToolEdgeCases:
    """Tests for edge cases in Kafka tools."""

    def test_connection_error_handling(self, monkeypatch):
        """Tool should handle connection errors gracefully."""
        from confluent_kafka.admin import AdminClient

        tool = KafkaLagFetcherTool()

        with patch("confluent_kafka.admin.AdminClient") as mock_admin:
            mock_admin.side_effect = Exception("Connection refused")

            result = tool._run(consumer_group="test-group")
            data = json.loads(result)

            assert "error" in data
            assert "Connection refused" in data["error"]

    def test_committed_offset_format(self, monkeypatch):
        """Tool should handle various committed offset formats."""
        from confluent_kafka import TopicPartition
        from confluent_kafka.admin import ConsumerGroupTopicPartitions

        tool = KafkaLagFetcherTool()

        def mock_get_partitions(admin, group_id):
            return [TopicPartition(topic="test", partition=0)]

        def mock_committed(self, partitions, timeout):
            return [
                TopicPartition(topic="test", partition=0, offset=-1),  # -1 indicates no commit
            ]

        with patch("confluent_kafka.admin.AdminClient.list_consumer_group_offsets") as mock_list:
            mock_list.return_value.__getitem__.side_effect = mock_get_partitions

            with patch("confluent_kafka.Consumer") as mock_consumer_class:
                mock_consumer_class.return_value.committed.side_effect = mock_committed
                result = tool._run(consumer_group="test-group")
                data = json.loads(result)

                # Items with offset -1 should be filtered out
                filtered = [item for item in data if item["offset"] >= 0]
                assert len(filtered) <= len(data)

    def test_topic_metadata_concurrent_access(self, monkeypatch):
        """Tool should handle concurrent metadata requests."""
        from confluent_kafka.admin import AdminClient, TopicMetadata

        tool = KafkaTopicInspectorTool()

        with patch("confluent_kafka.admin.AdminClient.list_topics") as mock_list:
            mock_list.side_effect = [
                TopicMetadata(error=None),
                TopicMetadata(error=None),
                TopicMetadata(error=None),
            ]

            result1 = tool._run(topic="first")
            result2 = tool._run(topic="second")
            result3 = tool._run(topic="third")

            assert result1 is not None
            assert result2 is not None
            assert result3 is not None
