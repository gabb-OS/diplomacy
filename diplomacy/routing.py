"""
Distance-vector routing: how a country decides which neighbour to hand a message to.

Every country knows only what its neighbours tell it: 
"these are the countries I can reach, and in how many hops" (a vector). 
From those vectors it computes its own routes (Bellman-Ford):

    cost to D  =  1 + the smallest cost to D among the neighbours' vectors

This module is pure logic. The node tells the table what happened (e.g. a neighbour is up or down, 
a vector arrived) and the table answers whether its routes changed
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

# A country this far away is considered unreachable. It must be more than the longest possible route
# (9 hops with 10 countries), but small:  stops the count-to-infinity after a failure
INFINITY = 16


@dataclass(frozen=True)
class Route:
    next_hop: str  # the neighbour to hand the message to
    cost: int      # number of borders to cross to reach the destination


class RoutingTable:
    def __init__(self, owner: str):
        self.owner = owner
        self.__vectors: dict[str, dict[str, int]] = {}  # neighbour (if up) -> its last vector
        self.__routes: dict[str, Route] = {}            # destination: best route, unreachable ones are absent

    @property
    def routes(self) -> dict[str, Route]:
        return dict(self.__routes)

    def next_hop(self, destination: str) -> str | None:
        """The neighbour to hand a message for `destination` to, None if it is unreachable."""
        route = self.__routes.get(destination)
        return route.next_hop if route is not None else None

    # EVENTS: recomputing routes if one of this event happens ------------------------
    def neighbour_up(self, neighbour: str) -> bool:
        # until its first vector arrives, all we know is that the neighbour itself is one hop away
        self.__vectors.setdefault(neighbour, {neighbour: 0})
        return self.__recompute()

    def neighbour_down(self, neighbour: str) -> bool:
        """Forgets all the neighbour told us, hence every route through it."""
        self.__vectors.pop(neighbour, None)
        return self.__recompute()

    def update(self, neighbour: str, vector: Mapping[str, int]) -> bool:
        """A vector replaces the previous one from the same neighbour: a country that is no longer
        in it is no longer reachable through that neighbour."""
        if neighbour not in self.__vectors:
            return False
        self.__vectors[neighbour] = {**vector, neighbour: 0}
        return self.__recompute()

    # ----------------------------------------------------------------------------

    def vector_for(self, neighbour: str) -> dict[str, int]:
        """What to tell a neighbour. Countries we reach *through* that neighbour are advertised as
        unreachable (split horizon with poisoned reverse): otherwise, once it loses its route, it
        would believe it can go through us, while we would send the message straight back to it."""
        vector = {destination: INFINITY if route.next_hop == neighbour else route.cost
                  for destination, route in self.__routes.items()}
        return {self.owner: 0, **vector}

    def __recompute(self) -> bool:
        """Recomputes every route from the neighbours' vectors (Bellman-Ford)."""
        routes: dict[str, Route] = {}
        for neighbour in sorted(self.__vectors):  # sorted: on equal costs the first neighbour in order wins
            for destination, distance in self.__vectors[neighbour].items():
                cost = distance + 1
                if destination == self.owner or cost >= INFINITY:
                    continue
                if destination not in routes or cost < routes[destination].cost:
                    routes[destination] = Route(neighbour, cost)
        changed = routes != self.__routes
        self.__routes = routes
        return changed
