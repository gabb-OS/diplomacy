"""The messages countries exchange."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Message:
    sender: str  # ISO code of the neighbour that sent this message (i.e. the last hop)


@dataclass(frozen=True)
class Hello(Message):
    name: str


@dataclass(frozen=True)
class Heartbeat(Message):
    """"I am still alive": sent periodically to every neighbour, it carries no data.
    Its only purpose is to keep a healthy link from ever being silent."""


@dataclass(frozen=True)
class RouteVector(Message):
    """The countries I can reach, and in how many hops: what a country tells a neighbour
    so that it can compute its own routes. It crosses one border only and is never forwarded."""
    costs: dict[str, int]


@dataclass(frozen=True)
class Data(Message):
    """A message from any country to any other, handed over from neighbour to neighbour."""
    src: str                # original sender
    dst: str                # original receiver
    payload: str
    ttl: int                # time to live
    path: tuple[str, ...]   # countries crossed so far
