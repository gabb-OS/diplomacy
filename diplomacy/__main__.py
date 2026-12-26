import argparse
from pathlib import Path

import diplomacy
import diplomacy.node


def arg_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Runs one country of the Diplomacy network")
    ap.prog = "python -m " + diplomacy.__name__
    node = ap.add_argument_group("node")
    node.add_argument("country", help="ISO code of the country to run, e.g. FR")
    node.add_argument("--topology", "-t", type=Path, default=diplomacy.DEFAULT_TOPOLOGY,
                      help="Topology JSON file")
    networking = ap.add_argument_group("networking")
    networking.add_argument("--host", "-H", default="127.0.0.1",
                            help="Interface to listen on (0.0.0.0 for all)")
    detection = ap.add_argument_group("failure detection")
    detection.add_argument("--heartbeat-period", type=float, default=diplomacy.Settings.heartbeat_period,
                           help="Seconds between two heartbeats to the same neighbour")
    detection.add_argument("--heartbeat-timeout", type=float, default=diplomacy.Settings.heartbeat_timeout,
                           help="Seconds of silence after which a neighbour is suspected")
    messages = ap.add_argument_group("messages")
    messages.add_argument("--send", nargs=2, metavar=("COUNTRY", "TEXT"),
                          help="Send a text to any country, as soon as there is a route to it")
    messages.add_argument("--every", type=float, metavar="SECONDS",
                          help="Repeat --send every SECONDS (default: send only once)")
    logging = ap.add_argument_group("logging")
    logging.add_argument("--log-level", "-l", default="INFO", help="DEBUG, INFO, WARNING, ...")
    return ap


def args_to_settings(args) -> diplomacy.Settings:
    settings = diplomacy.Settings()
    settings.country = args.country.upper()
    settings.topology = args.topology
    settings.host = args.host
    settings.heartbeat_period = args.heartbeat_period
    settings.heartbeat_timeout = args.heartbeat_timeout
    settings.log_level = args.log_level
    if args.send is not None:
        destination, text = args.send
        settings.send = (destination.upper(), text)
        settings.send_every = args.every
    return settings


parser = arg_parser()
args = parser.parse_args()
if args.every is not None and (args.send is None or args.every <= 0):
    parser.error("--every needs --send and a positive number of seconds")
diplomacy.node.main(args_to_settings(args))
