"""Tool: Fetch consumer-group lag from a Kafka cluster."""

from __future__ import annotations

import json
from typing import Type

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient
from crewai.tools import BaseTool
from pydantic import BaseModel, Field

from kafka_lag_monitor.config.settings import settings


# ---------------------------------------------------------------------------
# Input schema
# ---------------------------------------------------------------------------
class KafkaLagInput(BaseModel):
    """Input schema for the Kafka lag tool."""
    consumer_group: str = Field(
        ..., description="The Kafka consumer group ID to inspect."
    )


# ---------------------------------------------------------------------------
# Helper – build admin / consumer configs
# ---------------------------------------------------------------------------
def _kafka_config() -> dict:
    cfg = {"bootstrap.servers": settings.kafka.bootstrap_servers}
    if settings.kafka.security_protocol != "PLAINTEXT":
        cfg["security.protocol"] = settings.kafka.security_protocol
    if settings.kafka.sasl_mechanism:
        cfg["sasl.mechanism"] = settings.kafka.sasl_mechanism
    if settings.kafka.sasl_username:
        cfg["sasl.username"] = settings.kafka.sasl_username
    if settings.kafka.sasl_password:
        cfg["sasl.password"] = settings.kafka.sasl_password
    return cfg


# ---------------------------------------------------------------------------
# Tool implementation
# ---------------------------------------------------------------------------
class KafkaLagFetcherTool(BaseTool):
    name: str = "kafka_lag_fetcher"
    description: str = (
        "Fetches the current consumer-group lag for every topic-partition "
        "assigned to the given consumer group. Returns a JSON array of objects "
        "with keys: topic, partition, current_offset, log_end_offset, lag."
    )
    args_schema: Type[BaseModel] = KafkaLagInput

    def _run(self, consumer_group: str) -> str:
        cfg = _kafka_config()
        admin = AdminClient(cfg)

        # Get committed offsets via a temporary consumer
        consumer_cfg = {**cfg, "group.id": consumer_group, "enable.auto.commit": False}
        consumer = Consumer(consumer_cfg)

        try:
            # List all topics the group is subscribed to
            committed = consumer.committed(
                self._get_topic_partitions(admin, consumer_group), timeout=10
            )
        except Exception as exc:
            return json.dumps({"error": str(exc)})
        finally:
            consumer.close()

        # Get high watermarks (log-end offsets)
        results = []
        tmp_consumer = Consumer({**cfg, "group.id": f"_lag_checker_{consumer_group}"})
        try:
            for tp in committed:
                if tp.offset < 0:
                    continue  # no committed offset
                low, high = tmp_consumer.get_watermark_offsets(tp, timeout=10)
                lag = high - tp.offset
                results.append({
                    "topic": tp.topic,
                    "partition": tp.partition,
                    "current_offset": tp.offset,
                    "log_end_offset": high,
                    "lag": lag,
                })
        finally:
            tmp_consumer.close()

        return json.dumps(results, indent=2)

    # ------------------------------------------------------------------
    @staticmethod
    def _get_topic_partitions(admin: AdminClient, group_id: str) -> list[TopicPartition]:
        """Return all TopicPartitions the group has committed offsets for."""
        from confluent_kafka import ConsumerGroupTopicPartitions

        future_map = admin.list_consumer_group_offsets(
            [ConsumerGroupTopicPartitions(group_id)]
        )
        for _gid, future in future_map.items():
            result: ConsumerGroupTopicPartitions = future.result()
            return result.topic_partitions
        return []
