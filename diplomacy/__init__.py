from dataclasses import dataclass
from pathlib import Path

DEFAULT_TOPOLOGY = Path(__file__).parent / "topologies" / "western_europe.json"


@dataclass
class Settings:
    country: str | None = None
    topology: Path = DEFAULT_TOPOLOGY
    host: str = "127.0.0.1"
    log_level: str = "INFO"
    heartbeat_period: float = 1.0   # heartbeat rate
    heartbeat_timeout: float = 3.0  # seconds without a heartbeat before considering a neighbour dead
    send: tuple[str, str] | None = None  # (destination, text) of a message to send
    send_every: float | None = None      # seconds between two sends, None = send it once
