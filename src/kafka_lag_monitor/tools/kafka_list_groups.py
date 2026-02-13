"""Tool: List all consumer groups on the Kafka cluster."""

from __future__ import annotations

import json
from typing import Type

from confluent_kafka.admin import AdminClient
from crewai.tools import BaseTool
from pydantic import BaseModel

from kafka_lag_monitor.tools.kafka_lag_fetcher import _kafka_config


class EmptyInput(BaseModel):
    """No input required."""
    pass


class KafkaListGroupsTool(BaseTool):
    name: str = "kafka_list_consumer_groups"
    description: str = (
        "Lists all consumer groups on the Kafka cluster. "
        "Returns a JSON array of objects with group_id, state, and type."
    )
    args_schema: Type[BaseModel] = EmptyInput

    def _run(self, **kwargs) -> str:
        admin = AdminClient(_kafka_config())
        future = admin.list_consumer_groups()
        result = future.result()

        groups = []
        for g in result.valid:
            groups.append({
                "group_id": g.group_id,
                "state": str(g.state),
                "type": str(g.type),
            })
        return json.dumps(groups, indent=2)
