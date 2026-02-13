"""Autonomous monitoring flow — runs the crew in a continuous loop."""

from __future__ import annotations

import time
from datetime import datetime, timezone

from crewai.flow.flow import Flow, start
from pydantic import BaseModel, Field
from rich.console import Console

from kafka_lag_monitor.config.settings import settings
from kafka_lag_monitor.crews.monitoring_crew import build_monitoring_crew

console = Console()


class MonitorState(BaseModel):
    """Persistent state across monitoring iterations."""
    iteration: int = 0
    last_run: str | None = None
    last_status: str = "unknown"
    consecutive_critical: int = 0


class KafkaMonitorFlow(Flow[MonitorState]):
    """
    A self-looping flow that:
      1. Kicks off the monitoring crew
      2. Records the result
      3. Sleeps for the configured interval
      4. Repeats
    """

    @start()
    def run_monitoring_loop(self) -> str:
        """Continuous monitoring loop."""
        interval = settings.agent.monitor_interval

        console.rule("[bold green]Kafka Lag Monitor — Starting Autonomous Loop")
        console.print(f"  Interval : {interval}s")
        console.print(f"  Threshold: {settings.agent.lag_threshold} messages")
        console.print(f"  LLM      : {settings.agent.llm_model}")
        console.print(f"  Groups   : {settings.kafka.consumer_groups or 'ALL'}")
        console.rule()

        while True:
            self.state.iteration += 1
            self.state.last_run = datetime.now(timezone.utc).isoformat()
            console.rule(
                f"[bold cyan]Iteration #{self.state.iteration}  —  {self.state.last_run}"
            )

            try:
                crew = build_monitoring_crew()
                result = crew.kickoff()
                report = result.raw if hasattr(result, "raw") else str(result)

                # Simple heuristic to track status
                lower = report.lower()
                if "critical" in lower:
                    self.state.last_status = "critical"
                    self.state.consecutive_critical += 1
                elif "degraded" in lower or "warning" in lower:
                    self.state.last_status = "degraded"
                    self.state.consecutive_critical = 0
                else:
                    self.state.last_status = "healthy"
                    self.state.consecutive_critical = 0

                console.print(f"\n[bold]Status: {self.state.last_status.upper()}")
                console.print(f"Consecutive critical runs: {self.state.consecutive_critical}")

            except KeyboardInterrupt:
                console.print("\n[yellow]Shutting down gracefully…")
                break
            except Exception as exc:
                console.print(f"[red]Error in iteration {self.state.iteration}: {exc}")

            console.print(f"\n💤 Sleeping {interval}s until next check…\n")
            try:
                time.sleep(interval)
            except KeyboardInterrupt:
                console.print("\n[yellow]Shutting down gracefully…")
                break

        return f"Monitor stopped after {self.state.iteration} iterations."
