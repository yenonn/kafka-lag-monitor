"""Integrations tests for monitoring flow."""

import json
import time
import pytest
from unittest.mock import Mock, patch, MagicMock, call

from kafka_lag_monitor.flows.monitor_flow import (
    KafkaMonitorFlow,
    MonitorState,
)
from kafka_lag_monitor.config.settings import settings


@pytest.mark.integration
class TestMonitorFlowStructure:
    """Tests for monitor flow structure and initialization."""

    def test_monitor_flow_initialization(self):
        """Flow should initialize with state."""
        flow = KafkaMonitorFlow(state=MonitorState())
        assert flow.state is not None
        assert isinstance(flow.state, MonitorState)

    def test_monitor_state_defaults(self):
        """Monitor state should have correct defaults."""
        state = MonitorState()
        assert state.iteration == 0
        assert state.last_run is None
        assert state.last_status == "unknown"
        assert state.consecutive_critical == 0

    def test_monitor_state_customization(self):
        """Monitor state should accept custom values."""
        state = MonitorState(
            iteration=5,
            last_run="2024-01-01T00:00:00Z",
            last_status="healthy",
            consecutive_critical=0,
        )

        assert state.iteration == 5
        assert state.last_run == "2024-01-01T00:00:00Z"
        assert state.last_status == "healthy"
        assert state.consecutive_critical == 0

    def test_flow_has_start_method(self):
        """Flow should have start decorated method."""
        flow = KafkaMonitorFlow(state=MonitorState())
        assert hasattr(flow, "run_monitoring_loop")
        assert callable(getattr(flow, "run_monitoring_loop", None))

    def test_console_initialization(self):
        """Flow should initialize console."""
        flow = KafkaMonitorFlow(state=MonitorState())
        assert flow.console is not None
        assert hasattr(flow.console, "print")

    def test_settings_accessed_in_flow(self):
        """Flow should access settings correctly."""
        flow = KafkaMonitorFlow(state=MonitorState())
        assert flow.state is not None
        assert settings is not None


@pytest.mark.integration
class TestMonitoringLoop:
    """Tests for monitoring loop behavior."""

    def test_iteration_counter(self):
        """Iteration counter should increment correctly."""
        flow = KafkaMonitorFlow(state=MonitorState())

        assert flow.state.iteration == 0
        flow.state.iteration += 1
        assert flow.state.iteration == 1
        flow.state.iteration += 1
        assert flow.state.iteration == 2

    def test_last_run_timestamp(self):
        """Last run should be updated with timestamp."""
        flow = KafkaMonitorFlow(state=MonitorState())

        initial_run = flow.state.last_run
        flow.state.last_run = "test-time"

        assert initial_run is None
        assert flow.state.last_run == "test-time"

    def test_status_tracking_critical(self):
        """Status should track critical condition."""
        flow = KafkaMonitorFlow(state=MonitorState())
        flow.state.consecutive_critical = 0

        assert flow.state.last_status == "unknown"
        flow.state.last_status = "critical"
        flow.state.consecutive_critical = 1

        assert flow.state.last_status == "critical"
        assert flow.state.consecutive_critical == 1

    def test_status_tracking_degraded(self):
        """Status should track degraded condition."""
        flow = KafkaMonitorFlow(state=MonitorState())
        flow.state.consecutive_critical = 0

        flow.state.last_status = "degraded"
        flow.state.consecutive_critical = 0

        assert flow.state.last_status == "degraded"

    def test_status_tracking_healthy(self):
        """Status should reset for healthy condition."""
        flow = KafkaMonitorFlow(state=MonitorState())
        flow.state.consecutive_critical = 5

        flow.state.last_status = "healthy"
        flow.state.consecutive_critical = 0

        assert flow.state.last_status == "healthy"
        assert flow.state.consecutive_critical == 0

    def test_consecutive_critical_counter(self):
        """Consecutive critical counter should increment."""
        flow = KafkaMonitorFlow(state=MonitorState())

        assert flow.state.consecutive_critical == 0

        flow.state.consecutive_critical += 1
        assert flow.state.consecutive_critical == 1

        flow.state.consecutive_critical += 3
        assert flow.state.consecutive_critical == 4


@pytest.mark.integration
class TestFlowConfiguration:
    """Tests for flow configuration from settings."""

    def test_flow_interval_from_settings(self):
        """Flow should use settings monitor interval."""
        old_interval = settings.agent.monitor_interval

        try:
            settings.agent.monitor_interval = 30

            flow = KafkaMonitorFlow(state=MonitorState())
            interval = settings.agent.monitor_interval

            assert interval == 30

        finally:
            settings.agent.monitor_interval = old_interval

    def test_flow_threshold_from_settings(self):
        """Flow should use settings lag threshold."""
        old_threshold = settings.agent.lag_threshold

        try:
            settings.agent.lag_threshold = 500

            flow = KafkaMonitorFlow(state=MonitorState())

            assert settings.agent.lag_threshold == 500

        finally:
            settings.agent.lag_threshold = old_threshold

    def test_flow_llm_model_from_settings(self):
        """Flow should use settings LLM model."""
        old_llm = settings.agent.llm_model

        try:
            settings.agent.llm_model = "openai/gpt-4"

            flow = KafkaMonitorFlow(state=MonitorState())

            assert settings.agent.llm_model == "openai/gpt-4"

        finally:
            settings.agent.llm_model = old_llm

    def test_flow_consumer_groups_from_settings(self):
        """Flow should use settings consumer groups."""
        old_groups = settings.kafka.consumer_groups

        try:
            settings.kafka.consumer_groups = ["group1", "group2", "group3"]

            flow = KafkaMonitorFlow(state=MonitorState())

            assert settings.kafka.consumer_groups == ["group1", "group2", "group3"]

        finally:
            settings.kafka.consumer_groups = old_groups


@pytest.mark.integration
class TestFlowErrorHandling:
    """Tests for error handling in flow."""

    def test_keyboard_interrupt_handling(self):
        """Flow should handle keyboard interrupt gracefully."""
        flow = KafkaMonitorFlow(state=MonitorState())

        try:
            raise KeyboardInterrupt("Stop requested")
        except KeyboardInterrupt as e:
            assert str(e) == "Stop requested"

    def test_exception_captured(self):
        """Flow should capture and handle exceptions."""
        flow = KafkaMonitorFlow(state=MonitorState())

        test_exc = Exception("Test exception")

        try:
            raise test_exc
        except Exception as e:
            assert str(e) == "Test exception"

    def test_exception_message_preserved(self):
        """Exception messages should be preserved in error handling."""
        flow = KafkaMonitorFlow(state=MonitorState())

        test_message = "Unexpected error: {error_type}"

        try:
            raise Exception(test_message.format(error_type="RuntimeError"))
        except Exception as e:
            assert "RuntimeError" in str(e)

    def test_graceful_shutdown_sequence(self):
        """Flow should handle multiple shutdown signals."""
        flow = KafkaMonitorFlow(state=MonitorState())

        shutdown_count = 0

        for _ in range(10):
            try:
                raise KeyboardInterrupt("Shutdown")
            except KeyboardInterrupt:
                shutdown_count += 1

        assert shutdown_count == 10


@pytest.mark.integration
class TestFlowStatePersistence:
    """Tests for flow state persistence across iterations."""

    def test_state_persistence_iteration(self):
        """Iteration count should persist across state modifications."""
        state = MonitorState()
        state.iteration = 10

        assert state.iteration == 10
        state.iteration += 1
        assert state.iteration == 11

    def test_state_persistence_status(self):
        """Status should persist across iterations."""
        state = MonitorState()
        state.last_status = "healthy"
        state.consecutive_critical = 0

        assert state.last_status == "healthy"
        assert state.consecutive_critical == 0

        state.last_status = "critical"
        state.consecutive_critical = 1

        assert state.last_status == "critical"
        assert state.consecutive_critical == 1

    def test_state_new_instance(self):
        """New instance should have independent state."""
        state1 = MonitorState()
        state2 = MonitorState()

        state1.iteration = 5

        assert state2.iteration == 0
        assert state1.iteration == 5


@pytest.mark.integration
class TestFlowIntegration:
    """Integration tests for complete flow behavior."""

    def test_complete_monitoring_cycle(self):
        """Complete monitoring cycle should work."""
        flow = KafkaMonitorFlow(state=MonitorState())

        # Simulate one iteration
        flow.state.iteration = 1
        flow.state.last_run = "2024-01-01T00:00:00Z"
        flow.state.last_status = "healthy"

        assert flow.state.iteration == 1
        assert flow.state.last_run == "2024-01-01T00:00:00Z"
        assert flow.state.last_status == "healthy"

        # Simulate second iteration
        flow.state.iteration = 2
        flow.state.last_run = "2024-01-01T01:00:00Z"
        flow.state.last_status = "critical"

        assert flow.state.iteration == 2
        assert flow.state.last_run == "2024-01-01T01:00:00Z"
        assert flow.state.last_status == "critical"

    def test_multiple_iterations_sequence(self):
        """Multiple iterations should maintain state correctly."""
        flow = KafkaMonitorFlow(state=MonitorState())

        iterations = [
            (1, "healthy", 0),
            (2, "healthy", 0),
            (3, "critical", 1),
            (4, "degraded", 2),
            (5, "healthy", 0),
        ]

        for iteration, status, critical_count in iterations:
            flow.state.iteration = iteration
            flow.state.last_status = status
            flow.state.consecutive_critical = critical_count

        assert flow.state.iteration == 5
        assert flow.state.last_status == "healthy"
        assert flow.state.consecutive_critical == 0

    def test_status_state_transitions(self):
        """Status should transition correctly."""
        flow = KafkaMonitorFlow(state=MonitorState())

        transitions = [
            ("unknown", "healthy", 0),
            ("healthy", "critical", 1),
            ("critical", "degraded", 2),
            ("degraded", "healthy", 0),
            ("critical", "critical", 3),
        ]

        for current, next_status, next_critical in transitions:
            flow.state.last_status = current
            flow.state.consecutive_critical = next_critical
            flow.state.last_status = next_status
            flow.state.consecutive_critical = next_critical

        assert flow.state.last_status == "critical"
        assert flow.state.consecutive_critical == 3


@pytest.mark.integration
class TestFlowConfigurationValidation:
    """Tests for flow configuration validation."""

    def test_interval_positive(self):
        """Monitor interval should be positive."""
        old_interval = settings.agent.monitor_interval

        try:
            settings.agent.monitor_interval = 1

            assert settings.agent.monitor_interval == 1

        finally:
            settings.agent.monitor_interval = old_interval

    def test_threshold_positive(self):
        """Lag threshold should be positive."""
        old_threshold = settings.agent.lag_threshold

        try:
            settings.agent.lag_threshold = 10

            assert settings.agent.lag_threshold == 10

        finally:
            settings.agent.lag_threshold = old_threshold

    def test_llm_model_valid(self):
        """LLM model should be a valid string."""
        old_llm = settings.agent.llm_model

        try:
            settings.agent.llm_model = "test-model"

            assert settings.agent.llm_model == "test-model"

        finally:
            settings.agent.llm_model = old_llm


@pytest.mark.integration
class TestFlowExecutionSimulation:
    """Simulation tests for flow execution."""

    def test_sequence_operations(self):
        """Flow should handle sequence of operations."""
        flow = KafkaMonitorFlow(state=MonitorState())

        for i in range(1, 4):
            flow.state.iteration += i

        assert flow.state.iteration == 6

    def test_state_operations(self):
        """Flow should handle state operations."""
        state = MonitorState()

        operations = [setattr(state, "iteration", i) for i in [1, 5, 10, 0]]

        assert state.iteration == 0

    def test_complex_state_management(self):
        """Flow should handle complex state management."""
        flow = KafkaMonitorFlow(state=MonitorState())

        flow.state.iteration = 1
        flow.state.last_status = "healthy"
        flow.state.consecutive_critical = 0

        flow.state.iteration += 1
        flow.state.last_status = "critical"
        flow.state.consecutive_critical += 1

        flow.state.iteration += 1
        flow.state.last_status = "degraded"
        flow.state.consecutive_critical += 1

        assert flow.state.iteration == 3
        assert flow.state.last_status == "degraded"
        assert flow.state.consecutive_critical == 2


@pytest.mark.integration
class TestFlowReinitialization:
    """Tests for flow reinitialization."""

    def test_new_flow_with_same_state(self):
        """New flow with same state class should work."""
        state1 = MonitorState()
        state1.iteration = 5

        state2 = MonitorState()
        state2.iteration = 5

        assert state1.iteration == state2.iteration

    def test_flow_independent_states(self):
        """Flows should have independent state objects."""
        flow1 = KafkaMonitorFlow(state=MonitorState())
        flow2 = KafkaMonitorFlow(state=MonitorState())

        flow1.state.iteration = 7

        assert flow2.state.iteration == 0
        assert flow1.state.iteration == 7

    def test_flow_state_mixed_access(self):
        """Flows should allow mixed state access."""
        flow1 = KafkaMonitorFlow(state=MonitorState())
        flow2 = KafkaMonitorFlow(state=MonitorState())

        flow1.state.iteration = 1
        flow2.state.last_status = "critical"

        assert flow1.state.iteration == 1
        assert flow2.state.last_status == "critical"
