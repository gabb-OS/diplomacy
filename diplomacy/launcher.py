"""Development helper: starts countries as separate OS processes on this machine.

    poetry run poe launch                   # the whole map
    poetry run poe launch --only PT ES FR   # just a few countries
"""

import argparse
import subprocess
import sys
from pathlib import Path

from diplomacy import DEFAULT_TOPOLOGY, Settings
from diplomacy.model import Topology


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m diplomacy.launcher")
    parser.add_argument("--topology", "-t", type=Path, default=DEFAULT_TOPOLOGY)
    parser.add_argument("--only", nargs="+", metavar="ID", help="Start only these countries")
    parser.add_argument("--log-level", "-l", default="INFO")
    parser.add_argument("--heartbeat-period", type=float, default=Settings.heartbeat_period)
    parser.add_argument("--heartbeat-timeout", type=float, default=Settings.heartbeat_timeout)
    args = parser.parse_args()

    topology = Topology.load(args.topology)
    ids = [cid.upper() for cid in args.only] if args.only else topology.country_ids

    processes = [
        subprocess.Popen([sys.executable, "-m", "diplomacy", cid,
                          "--topology", str(args.topology.resolve()), "--log-level", args.log_level,
                          "--heartbeat-period", str(args.heartbeat_period),
                          "--heartbeat-timeout", str(args.heartbeat_timeout)])
        for cid in ids
    ]
    print(f"# Started {len(processes)} countries: {' '.join(ids)}. Press Ctrl+C to stop.", flush=True)
    try:
        for process in processes:
            process.wait()
    except KeyboardInterrupt:
        pass
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
        for process in processes:
            process.wait()


if __name__ == "__main__":
    main()
