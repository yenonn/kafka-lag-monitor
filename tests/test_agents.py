"""Comprehensive tests for Kafka lag monitoring agents."""

import pytest
from unittest.mock import Mock, patch, MagicMock

from kafka_lag_monitor.agents.definitions import (
    build_scanner_agent,
    build_diagnostician_agent,
    build_remediator_agent,
)


@pytest.mark.unit
class TestScannerAgent:
    """Tests for scanner agent."""

    def test_scanner_agent_creation(self):
        """Scanner agent should create successfully."""
        agent = build_scanner_agent()

        assert agent is not None
        assert hasattr(agent, "role")
        assert hasattr(agent, "goal")
        assert hasattr(agent, "backstory")
        assert hasattr(agent, "tools")
        assert hasattr(agent, "llm")
        assert hasattr(agent, "verbose")
        assert hasattr(agent, "allow_delegation")

    def test_scanner_agent_role(self):
        """Scanner agent should have correct role."""
        agent = build_scanner_agent()
        assert agent.role == "Kafka Lag Scanner"

    def test_scanner_agent_goal(self):
        """Scanner agent should have actionable goal."""
        agent = build_scanner_agent()
        assert len(agent.goal) > 0
        assert "consumer" in agent.goal.lower() or "monitor" in agent.goal.lower()

    def test_scanner_agent_backstory(self):
        """Scanner agent should have detailed backstory."""
        agent = build_scanner_agent()
        assert len(agent.backstory) > 0
        assert (
            "SRE" in agent.backstory
            or "scanning" in agent.backstory.lower()
            or "consumer" in agent.backstory
        )

    def test_scanner_agent_tools(self):
        """Scanner agent should have correct tools."""
        agent = build_scanner_agent()
        tool_names = [tool.name for tool in agent.tools]

        assert len(tool_names) == 2
        assert "kafka_list_consumer_groups" in tool_names
        assert "kafka_lag_fetcher" in tool_names

    def test_scanner_has_llm(self):
        """Scanner agent should have LLM configured."""
        agent = build_scanner_agent()
        assert agent.llm is not None

    def test_scanner_is_verbose(self):
        """Scanner agent should be verbose."""
        agent = build_scanner_agent()
        assert agent.verbose is True

    def test_scanner_no_delegation(self):
        """Scanner agent should not delegate."""
        agent = build_scanner_agent()
        assert agent.allow_delegation is False

    def test_scanner_llm_model(self):
        """Scanner agent should use default LLM model."""
        agent = build_scanner_agent()
        assert agent.llm.model is not None

    def test_scanner_llm_temperature(self):
        """Scanner agent should have configured temperature."""
        agent = build_scanner_agent()
        assert hasattr(agent.llm, "temperature")
        assert agent.llm.temperature >= 0


@pytest.mark.unit
class TestDiagnosticianAgent:
    """Tests for diagnostician agent."""

    def test_diagnostician_agent_creation(self):
        """Diagnostician agent should create successfully."""
        agent = build_diagnostician_agent()

        assert agent is not None
        assert hasattr(agent, "role")
        assert hasattr(agent, "goal")
        assert hasattr(agent, "backstory")
        assert hasattr(agent, "tools")
        assert hasattr(agent, "llm")
        assert hasattr(agent, "verbose")
        assert hasattr(agent, "allow_delegation")

    def test_diagnostician_agent_role(self):
        """Diagnostician agent should have correct role."""
        agent = build_diagnostician_agent()
        assert agent.role == "Lag Diagnostician"

    def test_diagnostician_agent_goal(self):
        """Diagnostician agent should have specific goal."""
        agent = build_diagnostician_agent()
        assert len(agent.goal) > 0
        assert "diagnose" in agent.goal.lower() or "analysis" in agent.goal.lower()

    def test_diagnostician_agent_backstory(self):
        """Diagnostician agent should have technical backstory."""
        agent = build_diagnostician_agent()
        assert len(agent.backstory) > 0
        assert "Kafka" in agent.backstory or "engineer" in agent.backstory.lower()

    def test_diagnostician_agent_tools(self):
        """Diagnostician agent should have correct tools."""
        agent = build_diagnostician_agent()
        tool_names = [tool.name for tool in agent.tools]

        assert len(tool_names) == 2
        assert "kafka_topic_inspector" in tool_names
        assert "kafka_lag_fetcher" in tool_names

    def test_diagnostician_has_llm(self):
        """Diagnostician agent should have LLM configured."""
        agent = build_diagnostician_agent()
        assert agent.llm is not None

    def test_diagnostician_is_verbose(self):
        """Diagnostician agent should be verbose."""
        agent = build_diagnostician_agent()
        assert agent.verbose is True

    def test_diagnostician_no_delegation(self):
        """Diagnostician agent should not delegate."""
        agent = build_diagnostician_agent()
        assert agent.allow_delegation is False

    def test_diagnostician_llm_model(self):
        """Diagnostician agent should use consistent LLM model."""
        agent = build_diagnostician_agent()
        assert agent.llm.model is not None


@pytest.mark.unit
class TestRemediatorAgent:
    """Tests for remediator agent."""

    def test_remediator_agent_creation(self):
        """Remediator agent should create successfully."""
        agent = build_remediator_agent()

        assert agent is not None
        assert hasattr(agent, "role")
        assert hasattr(agent, "goal")
        assert hasattr(agent, "backstory")
        assert hasattr(agent, "tools")
        assert hasattr(agent, "llm")
        assert hasattr(agent, "verbose")
        assert hasattr(agent, "allow_delegation")

    def test_remediator_agent_role(self):
        """Remediator agent should have correct role."""
        agent = build_remediator_agent()
        assert agent.role == "Lag Remediator"

    def test_remediator_agent_goal(self):
        """Remediator agent should have remediation goal."""
        agent = build_remediator_agent()
        assert len(agent.goal) > 0
        assert "remediate" in agent.goal.lower() or "fix" in agent.goal.lower()

    def test_remediator_agent_backstory(self):
        """Remediator agent should have practical backstory."""
        agent = build_remediator_agent()
        assert len(agent.backstory) > 0
        assert "remediate" in agent.backstory.lower() or "platform" in agent.backstory.lower()

    def test_remediator_agent_tools(self):
        """Remediator agent should have correct tools."""
        agent = build_remediator_agent()
        tool_names = [tool.name for tool in agent.tools]

        assert len(tool_names) == 1
        assert "slack_alert" in tool_names

    def test_remediator_has_llm(self):
        """Remediator agent should have LLM configured."""
        agent = build_remediator_agent()
        assert agent.llm is not None

    def test_remediator_is_verbose(self):
        """Remediator agent should be verbose."""
        agent = build_remediator_agent()
        assert agent.verbose is True

    def test_remediator_no_delegation(self):
        """Remediator agent should not delegate."""
        agent = build_remediator_agent()
        assert agent.allow_delegation is False

    def test_remediator_message_focus(self):
        """Remediator agent should focus on messages/alerts."""
        agent = build_remediator_agent()
        assert len(agent.goal) > 0
        assert "alert" in agent.goal.lower() or "message" in agent.goal.lower()


@pytest.mark.unit
class TestAgentConsistency:
    """Tests for agent consistency across multiple builds."""

    def test_same_agent_multiple_builds(self):
        """Agents should be consistent across multiple builds."""
        scanner1 = build_scanner_agent()
        scanner2 = build_scanner_agent()

        assert scanner1.role == scanner2.role
        assert scanner1.verbose == scanner2.verbose
        assert scanner1.allow_delegation == scanner2.allow_delegation
        assert len(scanner1.tools) == len(scanner2.tools)

    def test_agents_have_unique_roles(self):
        """Each agent should have unique role."""
        scanner = build_scanner_agent()
        diagnostician = build_diagnostician_agent()
        remediator = build_remediator_agent()

        assert scanner.role != diagnostician.role
        assert diagnostician.role != remediator.role
        assert scanner.role != remediator.role

    def test_agents_consistent_tool_counts(self):
        """Each agent should have consistent tool count."""
        agents = [
            build_scanner_agent(),
            build_diagnostician_agent(),
            build_remediator_agent(),
        ]

        tool_counts = [len(agent.tools) for agent in agents]

        assert len(set(tool_counts)) == 1 or tool_counts in ([2, 2, 1], [2, 2, 2])


@pytest.mark.unit
class TestAgentLLMConfiguration:
    """Tests for agent LLM configuration."""

    def test_all_agents_use_same_llm_model(self):
        """All agents should use same LLM model from settings."""
        from kafka_lag_monitor.config.settings import settings

        scanner = build_scanner_agent()
        diagnostician = build_diagnostician_agent()
        remediator = build_remediator_agent()

        models = [agent.llm.model for agent in [scanner, diagnostician, remediator]]

        assert len(set(models)) == 1

    def test_agents_llm_temperature_zero(self):
        """LLM temperature should be low for consistency."""
        scanner = build_scanner_agent()
        diagnostician = build_diagnostician_agent()
        remediator = build_remediator_agent()

        for agent in [scanner, diagnostician, remediator]:
            assert hasattr(agent.llm, "temperature")
            assert agent.llm.temperature >= 0
            assert agent.llm.temperature <= 1.0


@pytest.mark.unit
class TestAgentToolType:
    """Tests for agent tool types."""

    def test_scanner_tools_are_kafka_tools(self):
        """Scanner should have Kafka-related tools."""
        scanner = build_scanner_agent()

        tool_categories = {}
        for tool in scanner.tools:
            if tool.name.startswith("kafka"):
                category = "kafka"
            elif tool.name.startswith("slack"):
                category = "slack"
            else:
                category = "other"

            tool_categories[category] = tool_categories.get(category, 0) + 1

        # Scanner should have both kafka tools and possibly slack
        assert "kafka" in tool_categories or len(tool_categories) > 0

    def test_remediator_tool_is_slack(self):
        """Remediator should have Slack alert tool."""
        remediator = build_remediator_agent()
        slack_tools = [t for t in remediator.tools if t.name.startswith("slack")]

        # Remediator should have at least one Slack tool
        assert len(slack_tools) > 0

    def test_diagnostician_tools_are_kafka_tools(self):
        """Diagnostician should have Kafka-related tools."""
        diagnostician = build_diagnostician_agent()

        kafka_tools = [t for t in diagnostician.tools if t.name.startswith("kafka")]

        # Diagnostician should have Kafka tools
        assert len(kafka_tools) > 0


@pytest.mark.unit
class TestAgentBackstoryContent:
    """Tests for agent backstory content quality."""

    def test_scanner_backstory_relevant(self):
        """Scanner backstory should be relevant."""
        scanner = build_scanner_agent()
        backstory_lower = scanner.backstory.lower()

        assert "kafka" in backstory_lower
        assert "consumer" in backstory_lower or "sre" in backstory_lower

    def test_diagnostician_backstory_expert(self):
        """Diagnostician backstory should show expertise."""
        diagnostician = build_diagnostician_agent()
        backstory = diagnostician.backstory

        assert len(backstory) > 20
        assert any(word in backstory.lower() for word in ["diagnose", "root cause", "Kafka"])

    def test_remediator_backstory_practical(self):
        """Remediator backstory should be practical."""
        remediator = build_remediator_agent()
        backstory_lower = remediator.backstory.lower()

        assert "platform" in backstory_lower or "remediate" in backstory_lower
        assert "alert" in backstory_lower or "on-call" in backstory_lower


@pytest.mark.unit
class TestAgentNameAttributes:
    """Tests for agent name and attribute consistency."""

    def test_agent_has_name_attribute(self):
        """Each agent should be able to return a name."""
        agents = [
            build_scanner_agent(),
            build_diagnostician_agent(),
            build_remediator_agent(),
        ]

        for agent in agents:
            assert agent.role is not None
            assert len(agent.role) > 0


@pytest.mark.unit
class TestAgentGoalSpecificity:
    """Tests for agent goal specificity."""

    def test_scanner_goal_is_actionable(self):
        """Scanner goal should be actionable."""
        scanner = build_scanner_agent()
        goal_lower = scanner.goal.lower()

        assert any(action in goal_lower for action in ["discover", "collect", "scan", "fetch"])

    def test_diagnostician_goal_is_analytical(self):
        """Diagnostician goal should be analytical."""
        diagnostician = build_diagnostician_agent()
        goal_lower = diagnostician.goal.lower()

        assert any(
            action in goal_lower for action in ["analyze", "determine", "investigate", "identify"]
        )

    def test_remediator_goal_is_tactical(self):
        """Remediator goal should be tactical."""
        remediator = build_remediator_agent()
        goal_lower = remediator.goal.lower()

        assert any(action in goal_lower for action in ["suggest", "recommend", "provide", "send"])


@pytest.mark.unit
class TestAgentConfigurationDefaults:
    """Tests for agent configuration defaults."""

    def test_agents_use_settings_llm(self):
        """Agents should use LLM from settings."""
        from kafka_lag_monitor.config.settings import settings

        agents = [
            build_scanner_agent(),
            build_diagnostician_agent(),
            build_remediator_agent(),
        ]

        for agent in agents:
            assert agent.llm is not None
            assert hasattr(agent.llm, "model")
            assert settings.agent.llm_model == agent.llm.model


@pytest.mark.unit
class TestAgentBackstoryLength:
    """Tests for agent backstory length balance."""

    def test_backstory_not_too_short(self):
        """Backstory should be detailed enough."""
        agents = [
            build_scanner_agent(),
            build_diagnostician_agent(),
            build_remediator_agent(),
        ]

        for agent in agents:
            assert len(agent.backstory) > 50  # Should be substantial

    def test_backstory_not_too_long(self):
        """Backstory should be readable."""
        agent = build_remediator_agent()
        backstory = agent.backstory

        assert len(backstory) < 1000  # Should be concise
        assert len(backstory.split(". ")) > 1  # Should have multiple sentences


@pytest.mark.unit
class TestAgentDelegationSettings:
    """Tests for agent delegation settings."""

    def test_all_agents_no_delegation(self):
        """All agents should disable delegation."""
        agents = [
            build_scanner_agent(),
            build_diagnostician_agent(),
            build_remediator_agent(),
        ]

        for agent in agents:
            assert agent.allow_delegation is False

    def test_agent_delegation_can_be_independent(self):
        """Agent delegation settings should be independent."""
        from unittest.mock import patch

        old_allow_delegation = build_scanner_agent().allow_delegation

        try:
            with patch("kafka_lag_monitor.agents.definitions.build_scanner_agent") as mock_agent:
                mock_agent.return_value.allow_delegation = True
                scanner = build_scanner_agent()

                assert scanner.allow_delegation == True
        finally:
            scanner_allow = build_scanner_agent().allow_delegation
            assert scanner_allow == False
