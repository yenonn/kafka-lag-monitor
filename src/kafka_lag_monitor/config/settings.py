"""Centralised configuration loaded from environment / .env file."""

from __future__ import annotations

import os
from pathlib import Path
from pydantic import BaseModel, Field
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[2] / ".env")


class KafkaSettings(BaseModel):
    bootstrap_servers: str = Field(default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    consumer_groups: list[str] = Field(default_factory=lambda: [
        g.strip()
        for g in os.getenv("KAFKA_CONSUMER_GROUPS", "").split(",")
        if g.strip()
    ])
    security_protocol: str = Field(default_factory=lambda: os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"))
    sasl_mechanism: str | None = Field(default_factory=lambda: os.getenv("KAFKA_SASL_MECHANISM"))
    sasl_username: str | None = Field(default_factory=lambda: os.getenv("KAFKA_SASL_USERNAME"))
    sasl_password: str | None = Field(default_factory=lambda: os.getenv("KAFKA_SASL_PASSWORD"))


class AlertSettings(BaseModel):
    slack_webhook_url: str | None = Field(default_factory=lambda: os.getenv("SLACK_WEBHOOK_URL"))
    pagerduty_api_key: str | None = Field(default_factory=lambda: os.getenv("PAGERDUTY_API_KEY"))


class AgentSettings(BaseModel):
    monitor_interval: int = Field(default_factory=lambda: int(os.getenv("MONITOR_INTERVAL_SECONDS", "60")))
    lag_threshold: int = Field(default_factory=lambda: int(os.getenv("LAG_THRESHOLD", "1000")))
    llm_model: str = Field(default_factory=lambda: os.getenv("LLM_MODEL", "openai/gpt-4o-mini"))


class Settings(BaseModel):
    kafka: KafkaSettings = Field(default_factory=KafkaSettings)
    alert: AlertSettings = Field(default_factory=AlertSettings)
    agent: AgentSettings = Field(default_factory=AgentSettings)


settings = Settings()
