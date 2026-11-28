# Networking abstractions shared by the transport layer
# Methods to parse ip address and ports, with some helpers
#Address.parse("127.0.0.1:8102")   # from a string
#Address.localhost(8102)           # 127.0.0.1:8102
#Address.any_interface(8102)       # 0.0.0.0:8102
#addr.as_tuple()                   # ("127.0.0.1", 8102), what asyncio wants

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Address:
    host: str
    port: int

    def __post_init__(self):
        if not 0 <= self.port <= 65535:
            raise ValueError("Port number must be between 0 and 65535")

    def __str__(self):
        return f"{self.host}:{self.port}"

    @classmethod
    def parse(cls, address: str) -> Address:
        host, port = address.rsplit(":", 1)
        return cls(host, int(port))

    @classmethod
    def localhost(cls, port: int) -> Address:
        return cls("127.0.0.1", port)

    @classmethod
    def any_interface(cls, port: int) -> Address:
        return cls("0.0.0.0", port)

    def as_tuple(self) -> tuple[str, int]:
        return self.host, self.port
