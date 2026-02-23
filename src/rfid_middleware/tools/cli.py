"""Command-line interface for the RFID tag read simulator.

Usage:
    python -m rfid_middleware.tools.cli [options]
    python -m rfid_middleware.tools [options]
"""

from __future__ import annotations

import argparse
import asyncio
import sys

import structlog

from rfid_middleware.tools.simulator import TagReadSimulator, TagSimulatorConfig


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="rfid-simulate",
        description=(
            "Simulate Impinj R700 tag reads and publish them to an MQTT broker. "
            "Useful for exercising the ingest pipeline without physical readers."
        ),
    )
    p.add_argument(
        "--broker-host",
        default="localhost",
        metavar="HOST",
        help="MQTT broker hostname (default: localhost)",
    )
    p.add_argument(
        "--broker-port",
        type=int,
        default=1883,
        metavar="PORT",
        help="MQTT broker port (default: 1883)",
    )
    p.add_argument(
        "--readers",
        nargs="+",
        default=["sim-reader-01", "sim-reader-02"],
        metavar="READER",
        help="Simulated reader names (default: sim-reader-01 sim-reader-02)",
    )
    p.add_argument(
        "--num-tags",
        type=int,
        default=50,
        metavar="N",
        help="Tag population size (default: 50)",
    )
    p.add_argument(
        "--rate",
        type=float,
        default=100.0,
        metavar="RPS",
        help="Target aggregate reads per second across all readers (default: 100)",
    )
    p.add_argument(
        "--batch-size",
        type=int,
        default=1,
        metavar="N",
        help="Tag reads per MQTT message; 1 mimics default R700 behaviour (default: 1)",
    )
    p.add_argument(
        "--duration",
        type=float,
        default=None,
        metavar="SECONDS",
        help="Seconds to run; omit or set to 0 for infinite (default: infinite)",
    )
    return p


def main() -> None:
    """Parse CLI arguments and run the tag read simulator."""
    parser = _build_parser()
    args = parser.parse_args()

    # Treat 0 (or negative) duration as "run forever".
    duration: float | None = (
        args.duration if (args.duration is not None and args.duration > 0) else None
    )

    config = TagSimulatorConfig(
        broker_host=args.broker_host,
        broker_port=args.broker_port,
        reader_names=args.readers,
        num_tags=args.num_tags,
        reads_per_second=args.rate,
        batch_size=args.batch_size,
        duration_seconds=duration,
    )

    simulator = TagReadSimulator(config)
    try:
        asyncio.run(simulator.run())
    except KeyboardInterrupt:
        log = structlog.get_logger(__name__)
        log.info("simulator_stopped", reason="keyboard_interrupt")
        print("Simulator stopped.", file=sys.stderr)


if __name__ == "__main__":
    main()
