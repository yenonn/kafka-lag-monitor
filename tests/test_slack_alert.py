"""Unit tests for SlackAlertTool."""

import json
import os
import pytest
from unittest.mock import Mock, patch, MagicMock

from kafka_lag_monitor.tools.slack_alert import (
    SlackAlertTool,
    SlackAlertInput,
)


@pytest.mark.integration
class TestSlackAlertTool:
    """Tests for SlackAlertTool."""

    def test_initialization(self):
        """Tool should initialize with correct metadata."""
        tool = SlackAlertTool()
        assert tool.name == "slack_alert"
        assert "slack" in tool.description.lower()
        assert tool.args_schema == SlackAlertInput

    def test_skipping_without_webhook(self):
        """Tool should skip when no webhook is configured."""
        tool = SlackAlertTool()
        with patch.dict(os.environ, {}, clear=True):
            result = tool._run(message="test message")
            data = json.loads(result)
            assert data["status"] == "skipped"
            assert "webhook" in data["reason"].lower()

    def test_skipping_with_empty_webhook(self):
        """Tool should skip when webhook URL is empty."""
        tool = SlackAlertTool()
        with patch.dict(os.environ, {"SLACK_WEBHOOK_URL": ""}):
            result = tool._run(message="test")
            data = json.loads(result)
            assert data["status"] == "skipped"

    def test_valid_webhook_execution(self, monkeypatch):
        """Tool should send alert to valid webhook."""
        tool = SlackAlertTool()

        mock_response = Mock()
        mock_response.status = 200

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/services/test"},
        ):
            with patch("urllib.request.urlopen") as mock_urlopen:
                mock_urlopen.return_value = mock_response
                result = tool._run(message="Test alert")
                data = json.loads(result)

                assert data["status"] == "sent"
                assert data["http_code"] == 200

    def test_invalid_webhook_url(self, monkeypatch):
        """Tool should handle invalid webhook URL gracefully."""
        tool = SlackAlertTool()

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://invalid-url-not-for-slack.com"},
        ):
            with patch("urllib.request.urlopen") as mock_urlopen:
                mock_urlopen.side_effect = Exception("Invalid URL")
                result = tool._run(message="Test")
                data = json.loads(result)

                assert data["status"] == "error"

    def test_http_errors(self, monkeypatch):
        """Tool should handle various HTTP errors."""
        tool = SlackAlertTool()

        mock_response = Mock()
        mock_response.status = 404

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/test"},
        ):
            with patch("urllib.request.urlopen") as mock_urlopen:
                mock_urlopen.return_value = mock_response
                result = tool._run(message="Test alert")
                data = json.loads(result)

                assert data["status"] == "sent"
                assert data["http_code"] == 404

    def test_connection_errors(self, monkeypatch):
        """Tool should handle connection errors."""
        tool = SlackAlertTool()

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/test"},
        ):
            with patch("urllib.request.urlopen") as mock_urlopen:
                mock_urlopen.side_effect = ConnectionError("Network error")
                result = tool._run(message="Test")
                data = json.loads(result)

                assert data["status"] == "error"
                assert "network" in data["detail"].lower()

    def test_timeout_error(self, monkeypatch):
        """Tool should handle timeout errors."""
        tool = SlackAlertTool()

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/test"},
        ):
            with patch("urllib.request.urlopen") as mock_urlopen:
                mock_urlopen.side_effect = TimeoutError("Request timeout")
                result = tool._run(message="Test")
                data = json.loads(result)

                assert data["status"] == "error"
                assert "timeout" in data["detail"].lower()

    def test_severity_levels(self, monkeypatch):
        """Tool should handle different severity levels."""
        tool = SlackAlertTool()

        mock_response = Mock()
        mock_response.status = 200

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/test"},
        ):
            with patch("urllib.request.urlopen") as mock_urlopen:
                mock_urlopen.return_value = mock_response
                result = tool._run(message="Test message", severity="critical")
                data = json.loads(result)
                assert data["status"] == "sent"

                result = tool._run(message="Test message", severity="warning")
                data = json.loads(result)
                assert data["status"] == "sent"

    def test_default_severity_level(self, monkeypatch):
        """Tool should use default severity if not specified."""
        tool = SlackAlertTool()

        mock_response = Mock()
        mock_response.status = 200

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/test"},
        ):
            with patch("urllib.request.urlopen") as mock_urlopen:
                mock_urlopen.return_value = mock_response
                result = tool._run(message="Test message")  # No severity
                parsed = json.loads(result)

                assert parsed["status"] == "sent"

    def test_message_payload_structure(self, monkeypatch):
        """Tool should send correct payload structure."""
        tool = SlackAlertTool()

        mock_response = Mock()
        mock_response.status = 200

        payload_store = {}

        def mock_open(req, *args, **kwargs):
            payload_store["payload"] = json.loads(req.data)
            return mock_response

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/test"},
        ):
            with patch("urllib.request.urlopen", side_effect=mock_open):
                result = tool._run(message="Test message", severity="warning")
                data = json.loads(result)
                assert data["status"] == "sent"

                payload = payload_store["payload"]
                assert "text" in payload
                assert "[WARNING]" in payload["text"]
                assert "Test message" in payload["text"]

    def test_emoji_mapping_for_severity(self, monkeypatch):
        """Tool should use correct emoji for severity levels."""
        tool = SlackAlertTool()

        mock_response = Mock()
        mock_response.status = 200

        payload_store = {}

        def mock_open(req, *args, **kwargs):
            payload_store["payload"] = json.loads(req.data)
            return mock_response

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/test"},
        ):
            with patch("urllib.request.urlopen", side_effect=mock_open):
                # Test critical severity
                result = tool._run(message="Test", severity="critical")
                payload = json.loads(payload_store["payload"])
                assert "🔴" in payload["text"]

                # Test warning severity
                result = tool._run(message="Test", severity="warning")
                payload = json.loads(payload_store["payload"])
                assert "🟡" in payload["text"]

                # Test info severity
                result = tool._run(message="Test", severity="info")
                payload = json.loads(payload_store["payload"])
                assert "🟢" in payload["text"]

    def test_unknown_severity_emoji(self, monkeypatch):
        """Tool should use default emoji for unknown severity."""
        tool = SlackAlertTool()

        mock_response = Mock()
        mock_response.status = 200

        payload_store = {}

        def mock_open(req, *args, **kwargs):
            payload_store["payload"] = json.loads(req.data)
            return mock_response

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/test"},
        ):
            with patch("urllib.request.urlopen", side_effect=mock_open):
                result = tool._run(message="Test", severity="unknown")
                payload = json.loads(payload_store["payload"])
                assert "⚪" in payload["text"]

    def test_special_characters_in_message(self, monkeypatch):
        """Tool should handle special characters in messages."""
        tool = SlackAlertTool()

        mock_response = Mock()
        mock_response.status = 200

        payload_store = {}

        def mock_open(req, *args, **kwargs):
            payload_store["payload"] = json.loads(req.data)
            return mock_response

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/test"},
        ):
            with patch("urllib.request.urlopen", side_effect=mock_open):
                special_message = "Test with 🚀 special characters & symbols"
                result = tool._run(message=special_message, severity="info")
                data = json.loads(result)
                assert data["status"] == "sent"
                assert special_message in payload_store["payload"]["text"]

    def test_content_type_headers(self, monkeypatch):
        """Tool should send correct Content-Type header."""
        tool = SlackAlertTool()

        mock_response = Mock()
        mock_response.status = 200

        headers_store = {}

        def mock_open(req, *args, **kwargs):
            headers_store["content_type"] = req.headers.get("Content-Type")
            return mock_response

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/test"},
        ):
            with patch("urllib.request.urlopen", side_effect=mock_open):
                result = tool._run(message="Test")
                data = json.loads(result)
                assert data["status"] == "sent"

                assert headers_store["content_type"] == "application/json"
                assert headers_store["content_type"] == "application/json"

    def test_timeout_parameter(self, monkeypatch):
        """Tool should use default timeout for requests."""
        tool = SlackAlertTool()

        mock_response = Mock()
        mock_response.status = 200

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/test"},
        ):
            with patch("urllib.request.urlopen") as mock_urlopen:
                mock_urlopen.return_value = mock_response
                result = tool._run(message="Test")

                call_args = mock_urlopen.call_args
                assert call_args[1]["timeout"] == 10


@pytest.mark.unit
class TestSlackToolConfiguration:
    """Tests for Slack AlertTool configuration."""

    def test_args_schema_validation(self):
        """Schema should validate message and severity fields."""
        msg = SlackAlertInput(message="Test", severity="critical")
        assert msg.message == "Test"
        assert msg.severity == "critical"

    def test_args_schema_defaults(self):
        """Schema should have defaults for optional fields."""
        msg = SlackAlertInput(message="Test")
        assert msg.severity == "warning"

    def test_severity_validation(self):
        """Schema should validate severity levels."""
        msg = SlackAlertInput(message="Test", severity="info")
        assert msg.severity == "info"

        msg = SlackAlertInput(message="Test", severity="warning")
        assert msg.severity == "warning"

        msg = SlackAlertInput(message="Test", severity="critical")
        assert msg.severity == "critical"

    def test_invalid_severity(self):
        """Schema should reject invalid severity."""
        with pytest.raises(ValueError):
            SlackAlertInput(message="Test", severity="invalid")

    def test_empty_message(self):
        """Schema should accept empty message."""
        msg = SlackAlertInput(message="")
        assert msg.message == ""


@pytest.mark.integration
class TestSlackIntegrationScenarios:
    """Integration test scenarios for Slack tool."""

    def test_full_alert_workflow(self, monkeypatch):
        """Test full alert workflow from environment to response."""
        tool = SlackAlertTool()

        mock_response = Mock()
        mock_response.status = 200

        payload_store = {}

        def mock_open(req, *args, **kwargs):
            payload = json.loads(req.data)
            payload_store["payload"] = payload
            return mock_response

        with patch.dict(
            os.environ,
            {
                "SLACK_WEBHOOK_URL": "https://hooks.slack.com/services/TEST",
                "MONITOR_INTERVAL_SECONDS": "30",
            },
        ):
            with patch("urllib.request.urlopen", side_effect=mock_open):
                result = tool._run(message=None, severity="critical")
                assert json.loads(result)["status"] == "sent"

                payload = payload_store["payload"]
                assert "🔴" in payload["text"]
                assert "[CRITICAL]" in payload["text"]
                assert payload["text"].length > 0

    def test_multiple_severity_levels(self, monkeypatch):
        """Test multiple severity levels in sequence."""
        tool = SlackAlertTool()

        mock_response = Mock()
        mock_response.status = 200

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/test"},
        ):
            with patch("urllib.request.urlopen") as mock_urlopen:
                mock_urlopen.return_value = mock_response

                test_cases = [
                    ("info", "🟢"),
                    ("warning", "🟡"),
                    ("critical", "🔴"),
                ]

                for severity, emoji in test_cases:
                    result = tool._run(message=f"Test {severity}", severity=severity)
                    data = json.loads(result)
                    assert data["status"] == "sent"
                    mock_urlopen.assert_called()

    def test_webhook_url_replacement(self, monkeypatch):
        """Tool should use environment variable for webhook URL."""
        tool = SlackAlertTool()

        new_webhook = "https://new-webhook.com/test"
        old_webhook = "https://old-webhook.com/test"

        with patch.dict(os.environ, {"SLACK_WEBHOOK_URL": new_webhook}):
            result = tool._run(message="Test")
            data = json.loads(result)

            assert data["status"] == "skipped"

            with patch.dict(os.environ, {"SLACK_WEBHOOK_URL": old_webhook}):
                result = tool._run(message="Test")
                data = json.loads(result)

                assert data["status"] == "skipped"


@pytest.mark.integration
class TestSlackEdgeCases:
    """Tests for edge cases in Slack tool."""

    def test_no_severity_parameter(self, monkeypatch):
        """Tool should work without severity parameter (uses default)."""
        tool = SlackAlertTool()

        mock_response = Mock()
        mock_response.status = 200

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/test"},
        ):
            with patch("urllib.request.urlopen") as mock_urlopen:
                mock_urlopen.return_value = mock_response
                result = tool._run("Test message")
                assert json.loads(result)["status"] == "sent"

    def test_unicode_message(self, monkeypatch):
        """Tool should handle unicode characters."""
        tool = SlackAlertTool()

        mock_response = Mock()
        mock_response.status = 200

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/test"},
        ):
            with patch("urllib.request.urlopen") as mock_urlopen:
                mock_urlopen.return_value = mock_response
                result = tool._run("Hello 世界 🌍")
                assert json.loads(result)["status"] == "sent"

    def test_long_message(self, monkeypatch):
        """Tool should handle long messages."""
        tool = SlackAlertTool()

        mock_response = Mock()
        mock_response.status = 200

        with patch.dict(
            os.environ,
            {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/test"},
        ):
            with patch("urllib.request.urlopen") as mock_urlopen:
                mock_urlopen.return_value = mock_response
                long_message = (
                    "This is a very long message that should still be sent to Slack properly. " * 5
                )
                result = tool._run(long_message)
                assert json.loads(result)["status"] == "sent"
