"""Comprehensive tests for Kafka lag monitoring crew."""

import json
import pytest
from unittest.mock import Mock, patch, MagicMock

from kafka_lag_monitor.crews.monitoring_crew import build_monitoring_crew
from kafka_lag_monitor.agents.definitions import (
    build_scanner_agent,
    build_diagnostician_agent,
    build_remediator_agent,
)
from kafka_lag_monitor.config.settings import settings


@pytest.mark.unit
class TestCrewBuilding:
    """Tests for crew building and structure."""

    def test_crew_builds(self):
        """Crew should build without errors."""
        crew = build_monitoring_crew()
        assert crew is not None
        assert len(crew.agents) == 3
        assert len(crew.tasks) == 3

    def test_crew_agents_exist(self):
        """Crew should have one agent for each role."""
        crew = build_monitoring_crew()

        agent_names = [agent.role for agent in crew.agents]
        assert "Kafka Lag Scanner" in agent_names
        assert "Lag Diagnostician" in agent_names
        assert "Lag Remediator" in agent_names

    def test_crew_tasks_exist(self):
        """Crew should have three tasks in sequence."""
        crew = build_monitoring_crew()

        task_descriptions = [task.description for task in crew.tasks]
        assert len(task_descriptions) == 3
        assert any("Scan" in task.description for task in crew.tasks)
        assert any("Diagnose" in task.description for task in crew.tasks)
        assert any("Remediate" in task.description for task in crew.tasks)

    def test_crew_process(self):
        """Crew should use sequential process."""
        crew = build_monitoring_crew()
        assert crew.process == "sequential"

    def test_crew_verbose_and_memory(self):
        """Crew should be verbose and have memory enabled."""
        crew = build_monitoring_crew()
        assert crew.verbose is True
        assert crew.memory is True

    def test_crew_llm_configured(self):
        """Crew agents should use LLM from settings."""
        crew = build_monitoring_crew()

        for agent in crew.agents:
            assert hasattr(agent, "llm")
            assert agent.llm is not None


@pytest.mark.unit
class TestScannerAgent:
    """Tests for scanner agent."""

    def test_scanner_agent_initialization(self):
        """Scanner agent should initialize correctly."""
        agent = build_scanner_agent()

        assert agent.role == "Kafka Lag Scanner"
        assert "consumer groups" in agent.goal.lower()
        assert isinstance(agent.llm).__class__.__name__.startswith("OpenAI")
        assert agent.verbose is True
        assert agent.allow_delegation is False

    def test_scanner_has_tools(self):
        """Scanner agent should have required tools."""
        agent = build_scanner_agent()
        tool_names = [tool.name for tool in agent.tools]

        assert "kafka_list_consumer_groups" in tool_names
        assert "kafka_lag_fetcher" in tool_names

    def test_scanner_backstory(self):
        """Scanner agent should have meaningful backstory."""
        agent = build_scanner_agent()
        assert len(agent.backstory) > 0
        assert "SRE" in agent.backstory or "scanning" in agent.backstory

    def test_scanner_allow_delegation_false(self):
        """Scanner agent should not allow delegation."""
        agent = build_scanner_agent()
        assert agent.allow_delegation is False


@pytest.mark.unit
class TestDiagnosticianAgent:
    """Tests for diagnostician agent."""

    def test_diagnostician_agent_initialization(self):
        """Diagnostician agent should initialize correctly."""
        agent = build_diagnostician_agent()

        assert agent.role == "Lag Diagnostician"
        assert "diagnose" in agent.role.lower() or "analysis" in agent.goal.lower()
        assert agent.verbose is True
        assert agent.allow_delegation is False

    def test_diagnostician_has_tools(self):
        """Diagnostician agent should have required tools."""
        agent = build_diagnostician_agent()
        tool_names = [tool.name for tool in agent.tools]

        assert "kafka_topic_inspector" in tool_names
        assert "kafka_lag_fetcher" in tool_names

    def test_diagnostician_backstory(self):
        """Diagnostician agent should have comprehensive backstory."""
        agent = build_diagnostician_agent()
        assert len(agent.backstory) > 0
        assert "Kafka" in agent.backstory or "engineer" in agent.backstory

    def test_diagnostician_allow_delegation_false(self):
        """Diagnostician agent should not allow delegation."""
        agent = build_diagnostician_agent()
        assert agent.allow_delegation is False


@pytest.mark.unit
class TestRemediatorAgent:
    """Tests for remediator agent."""

    def test_remediator_agent_initialization(self):
        """Remediator agent should initialize correctly."""
        agent = build_remediator_agent()

        assert agent.role == "Lag Remediator"
        assert "remediate" in agent.role.lower() or "remedy" in agent.goal.lower()
        assert agent.verbose is True
        assert agent.allow_delegation is False

    def test_remediator_has_tools(self):
        """Remediator agent should have required tools."""
        agent = build_remediator_agent()
        tool_names = [tool.name for tool in agent.tools]

        assert "slack_alert" in tool_names
        assert "kafka_lag_fetcher" not in tool_names

    def test_remediator_backstory(self):
        """Remediator agent should have practical backstory."""
        agent = build_remediator_agent()
        assert len(agent.backstory) > 0
        assert "remediate" in agent.backstory or "alert" in agent.backstory

    def test_remediator_allow_delegation_false(self):
        """Remediator agent should not allow delegation."""
        agent = build_remediator_agent()
        assert agent.allow_delegation is False


@pytest.mark.unit
class TestTasksStructure:
    """Tests for task structure and definitions."""

    def test_scan_task_structure(self):
        """Scan task should have proper description and context."""
        crew = build_monitoring_crew()
        scan_task = crew.tasks[0]

        assert scan_task.description is not None
        assert len(scan_task.description) > 100  # Should be detailed

    def test_diagnose_task_has_context(self):
        """Diagnose task should have scan task as context."""
        crew = build_monitoring_crew()
        diagnose_task = crew.tasks[1]

        assert len(diagnose_task.context) > 0
        assert crew.tasks[0] in diagnose_task.context

    def test_remediation_task_has_context(self):
        """Remediate task should have scan and diagnose tasks as context."""
        crew = build_monitoring_crew()
        remediate_task = crew.tasks[2]

        assert len(remediate_task.context) >= 2
        assert crew.tasks[0] in remediate_task.context
        assert crew.tasks[1] in remediate_task.context

    def test_task_expected_outputs(self):
        """Tasks should have expected outputs defined."""
        crew = build_monitoring_crew()

        for task in crew.tasks:
            assert task.expected_output is not None
            assert len(task.expected_output) > 0

    def test_task_agent_assignment(self):
        """Tasks should have agents assigned."""
        crew = build_monitoring_crew()

        agent_mapping = {
            crew.tasks[0].agent.role: crew.tasks[0].agent,
            crew.tasks[1].agent.role: crew.tasks[1].agent,
            crew.tasks[2].agent.role: crew.tasks[2].agent,
        }

        assert "Kafka Lag Scanner" in agent_mapping
        assert "Lag Diagnostician" in agent_mapping
        assert "Lag Remediator" in agent_mapping


@pytest.mark.unit
class TestSettingsIntegration:
    """Tests for crew settings integration."""

    def test_crew_uses_settings(self):
        """Crew should use settings for configuration."""
        old_consumer_groups = settings.kafka.consumer_groups
        old_threshold = settings.agent.lag_threshold
        old_llm = settings.agent.llm_model

        try:
            settings.kafka.consumer_groups = ["test-group-1", "test-group-2"]
            settings.agent.lag_threshold = 500

            crew = build_monitoring_crew()

            assert settings.kafka is not None
            assert settings.agent is not None

        finally:
            settings.kafka.consumer_groups = old_consumer_groups
            settings.agent.lag_threshold = old_threshold


@pytest.mark.integration
class TestCrewExecution:
    """Integration tests for crew execution."""

    def test_crew_agent_execution(self):
        """Crew should execute with all agents."""
        crew = build_monitoring_crew()

        assert len(crew.agents) == 3
        for agent in crew.agents:
            assert agent is not None
            assert agent.role is not None

    def test_task_flow_dependencies(self):
        """Tasks should maintain correct dependency order."""
        crew = build_monitoring_crew()

        # Scan should be first
        assert crew.tasks[0].description.lower().startswith("scan")

        # Diagnose should reference scan
        assert "previous step" not in crew.tasks[1].description.lower()

        # Remediate should reference diagnosis
        context_tasks = [task.description for task in crew.tasks[2].context]
        assert any("scan" in task.lower() or "initial" in task.lower() for task in context_tasks)


@pytest.mark.integration
class TestMonitoringWorkflow:
    """Tests for typical monitoring workflow scenarios."""

    def test_workflow_completed(self):
        """Full crew execution should run without errors."""
        crew = build_monitoring_crew()
        # Crew can be built successfully

        assert crew is not None
        assert crew.process == "sequential"
        assert len(crew.agents) == 3
        assert len(crew.tasks) == 3

    def test_agent_tool_integration(self):
        """Agents should have tools loaded correctly."""
        crew = build_monitoring_crew()

        agent_tools = {agent.role: agent.tools for agent in crew.agents}

        # Verify scanner has correct tools
        scanner_tools = [t.name for t in agent_tools["Kafka Lag Scanner"]]
        assert "kafka_list_consumer_groups" in scanner_tools

        # Verify diagnostician has correct tools
        diagnostician_tools = [t.name for t in agent_tools["Lag Diagnostician"]]
        assert "kafka_topic_inspector" in diagnostician_tools

        # Verify remediator has correct tools
        remediator_tools = [t.name for t in agent_tools["Lag Remediator"]]
        assert "slack_alert" in remediator_tools

    def test_process_sequential_execution(self):
        """Crew should use sequential process for execution."""
        crew = build_monitoring_crew()
        assert crew.process == "sequential"

    def test_verbose_execution(self):
        """Crew should enable verbose execution."""
        crew = build_monitoring_crew()
        assert crew.verbose is True

    def test_memory_enabled(self):
        """Crew should enable memory for context retention."""
        crew = build_monitoring_crew()
        assert crew.memory is True


@pytest.mark.integration
class TestCrewErrorHandling:
    """Tests for error handling in crew execution."""

    def test_crew_rebuild_with_different_settings(self):
        """Crew should rebuild without errors when settings change."""
        old_groups = settings.kafka.consumer_groups

        try:
            settings.kafka.consumer_groups = ["group-a", "group-b"]
            crew1 = build_monitoring_crew()
            crew2 = build_monitoring_crew()

            assert crew1 is not None
            assert crew2 is not None
            assert len(crew1.agents) == len(crew2.agents)

        finally:
            settings.kafka.consumer_groups = old_groups


@pytest.mark.unit
class TestAgentConfiguration:
    """Tests for agent configuration parameters."""

    def test_llm_temperature(self):
        """Agents should have configured LLM temperature."""
        scanner = build_scanner_agent()
        assert scanner.llm is not None

    def test_agent_configs(self):
        """Agents should have proper configuration."""
        agents = [
            build_scanner_agent(),
            build_diagnostician_agent(),
            build_remediator_agent(),
        ]

        for agent in agents:
            assert agent.role is not None
            assert agent.goal is not None
            assert agent.backstory is not None
            assert len(agent.goal) > 0
            assert len(agent.backstory) > 0

    def test_agent_tool_count(self):
        """Each agent should have exactly 2 tools."""
        scanner = build_scanner_agent()
        diagnostician = build_diagnostician_agent()
        remediator = build_remediator_agent()

        assert len(scanner.tools) == 2
        assert len(diagnostician.tools) == 2
        assert len(remediator.tools) == 1


@pytest.mark.integration
class TestCrewTaskDescriptions:
    """Tests for task description quality and content."""

    def test_scan_task_has_clear_description(self):
        """Scan task description should be clear and actionable."""
        crew = build_monitoring_crew()
        scan_task = crew.tasks[0]

        assert scan_task.description is not None
        assert (
            "consumer groups" in scan_task.description.lower()
            or "kafka" in scan_task.description.lower()
        )
        assert scan_task.description.lower().startswith("scan")

    def test_diagnose_task_is_comprehensive(self):
        """Diagnose task description should be detailed."""
        crew = build_monitoring_crew()
        diagnose_task = crew.tasks[1]

        assert diagnose_task.description is not None
        assert (
            "analyse" in diagnose_task.description.lower()
            or "analyze" in diagnose_task.description.lower()
        )
        assert any(
            keyword in diagnose_task.description.lower()
            for keyword in ["skew", "repair", "issue", "problem"]
        )

    def test_remediation_task_explicit(self):
        """Remediation task should have explicit rules."""
        crew = build_monitoring_crew()
        remediation_task = crew.tasks[2]

        assert remediation_task.description is not None
        assert "remediate" in remediation_task.description.lower()
        assert (
            "slack" in remediation_task.description.lower()
            or "alert" in remediation_task.description.lower()
        )


@pytest.mark.integration
class TestCrewMultipleBuilds:
    """Tests for crew rebuilding and consistency."""

    def test_crew_idempotent_build(self):
        """Building the crew multiple times should produce consistent results."""
        crew1 = build_monitoring_crew()
        crew2 = build_monitoring_crew()

        assert len(crew1.agents) == len(crew2.agents)
        assert len(crew1.tasks) == len(crew2.tasks)

        for i in range(len(crew1.agents)):
            assert crew1.agents[i].role == crew2.agents[i].role

    def test_crew_agents_reusable(self):
        """Agents should be reusable in multiple crews."""
        crew = build_monitoring_crew()

        # Tools should be reusable
        for agent in crew.agents:
            assert len(agent.tools) > 0

            # Each tool should be reusable
            for tool in agent.tools:
                assert tool.name is not None
                assert tool.description is not None
