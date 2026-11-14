from dataclasses import dataclass
from pathlib import Path

DEFAULT_TOPOLOGY = Path(__file__).parent / "topologies" / "western_europe.json"


@dataclass
class Settings:
    country: str | None = None
    topology: Path = DEFAULT_TOPOLOGY
    host: str = "127.0.0.1"
    log_level: str = "INFO"
