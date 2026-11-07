"""The messages countries exchange."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Message:
    sender: str  # ISO code of the neighbour that sent this message (i.e. the last hop)


@dataclass(frozen=True)
class Hello(Message):
    name: str
