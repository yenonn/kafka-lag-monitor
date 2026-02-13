"""Tool: Inspect Kafka topic metadata and consumer group details."""

from __future__ import annotations

import json
from typing import Type

from confluent_kafka.admin import AdminClient
from crewai.tools import BaseTool
from pydantic import BaseModel, Field

from kafka_lag_monitor.config.settings import settings
from kafka_lag_monitor.tools.kafka_lag_fetcher import _kafka_config


class TopicInspectInput(BaseModel):
    """Input schema for the topic inspector tool."""
    topic: str = Field(..., description="Kafka topic name to inspect.")


class KafkaTopicInspectorTool(BaseTool):
    name: str = "kafka_topic_inspector"
    description: str = (
        "Inspects a Kafka topic and returns metadata: partition count, "
        "replication factor, per-partition leaders, ISR counts, and "
        "configuration overrides. Useful for diagnosing why lag may be high."
    )
    args_schema: Type[BaseModel] = TopicInspectInput

    def _run(self, topic: str) -> str:
        admin = AdminClient(_kafka_config())
        md = admin.list_topics(topic=topic, timeout=10)

        topic_md = md.topics.get(topic)
        if topic_md is None:
            return json.dumps({"error": f"Topic '{topic}' not found"})
        if topic_md.error is not None:
            return json.dumps({"error": str(topic_md.error)})

        partitions = []
        for pid, p in sorted(topic_md.partitions.items()):
            partitions.append({
                "partition": pid,
                "leader": p.leader,
                "replicas": list(p.replicas),
                "isr": list(p.isrs),
                "isr_count": len(p.isrs),
            })

        # Fetch topic config overrides
        from confluent_kafka.admin import ConfigResource, ResourceType
        resource = ConfigResource(ResourceType.TOPIC, topic)
        config_future = admin.describe_configs([resource])
        config_entries = {}
        for _res, fut in config_future.items():
            cfg = fut.result()
            for name, entry in cfg.items():
                if not entry.is_default:
                    config_entries[name] = entry.value

        return json.dumps({
            "topic": topic,
            "partition_count": len(partitions),
            "partitions": partitions,
            "config_overrides": config_entries,
        }, indent=2)
