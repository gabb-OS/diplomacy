"""
Domain model: the political map as a graph (countries = nodes, borders = links)
 this file is what the rest of the application queries to function. When a node boots up, it asks this Topology object:

    "Who am I?" (topology.country("FR"))
    "What port do I listen on?" (country.port)
    "Who do I connect to?" (topology.neighbours("FR"))
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Country:
    id: str     # ISO 2 letters code -> "FR"
    name: str
    port: int


class Topology:
    """Immutable, undirected graph of countries. Every node loads the same file,
    but each node only *uses* its own row: its port and its neighbours."""

    def __init__(self, countries: Iterable[Country], borders: Iterable[tuple[str, str]]):
        self.__countries: dict[str, Country] = {}
        for country in countries:
            if country.id in self.__countries:
                raise ValueError(f"Duplicate country: {country.id}")
            self.__countries[country.id] = country

        ports = [c.port for c in self.__countries.values()]
        if len(set(ports)) != len(ports):
            raise ValueError("Every country must have a distinct port")

        self.__adjacency: dict[str, set[str]] = {cid: set() for cid in self.__countries}
        for a, b in borders:
            if a not in self.__countries or b not in self.__countries:
                raise ValueError(f"Border {a}-{b} references an unknown country")
            if a == b:
                raise ValueError(f"A country cannot border itself: {a}")
            self.__adjacency[a].add(b)
            self.__adjacency[b].add(a)

    @classmethod
    def load(cls, path: str | Path) -> Topology:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        countries = [
            Country(id=cid, name=info["name"], port=int(info["port"]))
            for cid, info in data["countries"].items()
        ]
        borders = [(a, b) for a, b in data["borders"]]
        return cls(countries, borders)

    @property
    def country_ids(self) -> list[str]:
        return sorted(self.__countries)

    def __contains__(self, country_id: object) -> bool:
        return country_id in self.__countries

    def country(self, country_id: str) -> Country:
        if country_id not in self.__countries:
            raise ValueError(f"Unknown country: {country_id}")
        return self.__countries[country_id]

    def neighbours(self, country_id: str) -> list[str]:
        return sorted(self.__adjacency[self.country(country_id).id])
