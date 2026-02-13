"""Entry point for the Kafka Lag Monitor agent."""

from __future__ import annotations

import argparse

from kafka_lag_monitor.flows.monitor_flow import KafkaMonitorFlow
from kafka_lag_monitor.crews.monitoring_crew import build_monitoring_crew


def main():
    parser = argparse.ArgumentParser(description="Kafka Lag Monitor — AI Agent")
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run the monitoring crew once and exit (no loop).",
    )
    args = parser.parse_args()

    if args.once:
        print("▶ Running a single monitoring pass…\n")
        crew = build_monitoring_crew()
        result = crew.kickoff()
        print("\n" + "=" * 60)
        print("FINAL REPORT")
        print("=" * 60)
        print(result.raw if hasattr(result, "raw") else result)
    else:
        flow = KafkaMonitorFlow()
        flow.kickoff()


if __name__ == "__main__":
    main()
