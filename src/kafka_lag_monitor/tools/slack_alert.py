"""Tool: Send alerts to Slack via incoming webhook."""

from __future__ import annotations

import json
import urllib.request
from typing import Type

from crewai.tools import BaseTool
from pydantic import BaseModel, Field

from kafka_lag_monitor.config.settings import settings


class SlackAlertInput(BaseModel):
    """Input schema for the Slack alert tool."""
    message: str = Field(..., description="The alert message to send to Slack.")
    severity: str = Field(
        default="warning",
        description="Severity level: info, warning, or critical.",
    )


class SlackAlertTool(BaseTool):
    name: str = "slack_alert"
    description: str = (
        "Sends an alert message to a configured Slack channel via webhook. "
        "Use severity='critical' for pages, 'warning' for attention-needed, "
        "'info' for informational updates."
    )
    args_schema: Type[BaseModel] = SlackAlertInput

    def _run(self, message: str, severity: str = "warning") -> str:
        webhook_url = settings.alert.slack_webhook_url
        if not webhook_url:
            return json.dumps({"status": "skipped", "reason": "No SLACK_WEBHOOK_URL configured"})

        emoji_map = {"critical": "🔴", "warning": "🟡", "info": "🟢"}
        emoji = emoji_map.get(severity, "⚪")

        payload = {
            "text": f"{emoji} *[{severity.upper()}] Kafka Lag Monitor*\n{message}",
        }

        req = urllib.request.Request(
            webhook_url,
            data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return json.dumps({"status": "sent", "http_code": resp.status})
        except Exception as exc:
            return json.dumps({"status": "error", "detail": str(exc)})
