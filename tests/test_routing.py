"""Routing logic alone: tables exchange vectors by hand, with no nodes and no sockets"""

import unittest

from diplomacy import DEFAULT_TOPOLOGY
from diplomacy.model import Topology
from diplomacy.routing import INFINITY, Route, RoutingTable


class TestRoutingTable(unittest.TestCase):
    """AA country,BB and CC neighbours"""

    def setUp(self):
        self.table = RoutingTable("AA")
        self.table.neighbour_up("BB")
        self.table.neighbour_up("CC")

    def test_neighbours_are_one_hop_away(self):
        self.assertEqual(self.table.routes, {"BB": Route("BB", 1), "CC": Route("CC", 1)})

    def test_far_country_is_learnt_from_a_neighbour(self):
        self.assertTrue(self.table.update("BB", {"BB": 0, "DD": 1}))
        self.assertEqual(self.table.routes["DD"], Route("BB", 2))
        self.assertEqual(self.table.next_hop("DD"), "BB")

    def test_shortest_route_wins(self):
        self.table.update("BB", {"BB": 0, "DD": 3})
        self.table.update("CC", {"CC": 0, "DD": 1})
        self.assertEqual(self.table.routes["DD"], Route("CC", 2))

    def test_equal_costs_are_resolved_in_alphabetical_order(self):
        self.table.update("CC", {"CC": 0, "DD": 1})
        self.table.update("BB", {"BB": 0, "DD": 1})
        self.assertEqual(self.table.next_hop("DD"), "BB")

    def test_unchanged_routes_are_reported_as_such(self):
        self.table.update("BB", {"BB": 0, "DD": 1})
        self.assertFalse(self.table.update("BB", {"BB": 0, "DD": 1}))
        self.assertFalse(self.table.neighbour_up("BB"))

    def test_losing_a_neighbour_falls_back_on_another_one(self):
        self.table.update("BB", {"BB": 0, "DD": 1})
        self.table.update("CC", {"CC": 0, "DD": 2})
        self.assertTrue(self.table.neighbour_down("BB"))
        self.assertEqual(self.table.routes["DD"], Route("CC", 3))
        self.assertIsNone(self.table.next_hop("BB"))

    def test_country_missing_from_a_new_vector_is_forgotten(self):
        self.table.update("BB", {"BB": 0, "DD": 1})
        self.assertTrue(self.table.update("BB", {"BB": 0}))
        self.assertIsNone(self.table.next_hop("DD"))

    def test_vector_from_a_neighbour_that_is_down_is_ignored(self):
        self.table.neighbour_down("BB")
        self.assertFalse(self.table.update("BB", {"BB": 0, "DD": 1}))
        self.assertIsNone(self.table.next_hop("DD"))

    def test_infinity_means_unreachable(self):
        self.table.update("BB", {"BB": 0, "DD": INFINITY, "EE": INFINITY - 1, "FF": INFINITY - 2})
        self.assertIsNone(self.table.next_hop("DD"))
        self.assertIsNone(self.table.next_hop("EE"))
        self.assertEqual(self.table.routes["FF"], Route("BB", INFINITY - 1))

    def test_no_route_to_ourselves(self):
        self.table.update("BB", {"BB": 0, "AA": 1})
        self.assertNotIn("AA", self.table.routes)

    def test_poisoned_reverse(self):
        self.table.update("BB", {"BB": 0, "DD": 1})
        self.assertEqual(self.table.vector_for("CC"), {"AA": 0, "BB": 1, "CC": INFINITY, "DD": 2})
        self.assertEqual(self.table.vector_for("BB"), {"AA": 0, "BB": INFINITY, "CC": 1, "DD": INFINITY})


class SimulatedMap:
    """The tables of a whole map, exchanging vectors in rounds."""

    def __init__(self, topology: dict[str, list[str]]):
        self.neighbours = topology
        self.tables = {country: RoutingTable(country) for country in topology}
        for country, table in self.tables.items():
            for neighbour in topology[country]:
                table.neighbour_up(neighbour)

    def crash(self, country: str) -> None:
        del self.tables[country]
        for neighbour in self.neighbours[country]:
            self.tables[neighbour].neighbour_down(country)

    def exchange(self) -> bool:
        """One round: everybody sends its vector to its neighbours. True if some routes changed."""
        vectors = [(sender, receiver, table.vector_for(receiver))
                   for sender, table in self.tables.items()
                   for receiver in self.neighbours[sender] if receiver in self.tables]
        changes = [self.tables[receiver].update(sender, vector) for sender, receiver, vector in vectors]
        return any(changes)

    def converge(self, max_rounds: int = 50) -> None:
        for _ in range(max_rounds):
            if not self.exchange():
                return
        raise AssertionError(f"Routes still changing after {max_rounds} rounds")

    def path(self, source: str, destination: str) -> list[str]:
        """The countries a message crosses, when each one hands it to its own next hop."""
        path = [source]
        while path[-1] != destination:
            hop = self.tables[path[-1]].next_hop(destination)
            assert hop is not None and hop not in path, f"no way from {source} to {destination}: {path}"
            path.append(hop)
        return path


class TestConvergence(unittest.TestCase):
    def test_line(self):
        line = SimulatedMap({"AA": ["BB"], "BB": ["AA", "CC"], "CC": ["BB", "DD"], "DD": ["CC"]})
        line.converge()
        self.assertEqual(line.tables["AA"].routes,
                         {"BB": Route("BB", 1), "CC": Route("BB", 2), "DD": Route("BB", 3)})

    def test_ring_goes_the_other_way_round_after_a_crash(self):
        ring = SimulatedMap({"AA": ["BB", "DD"], "BB": ["AA", "CC"], "CC": ["BB", "DD"], "DD": ["AA", "CC"]})
        ring.converge()
        self.assertEqual(ring.path("AA", "CC"), ["AA", "BB", "CC"])
        ring.crash("BB")
        ring.converge()
        self.assertEqual(ring.path("AA", "CC"), ["AA", "DD", "CC"])
        self.assertIsNone(ring.tables["AA"].next_hop("BB"))

    def test_count_to_infinity_happens_in_a_triangle_but_ends(self):
        # Poisoned reverse prevents loops between two countries, not among three:
        # when DD crashes, the stale news about it goes round the triangle, one hop longer each time
        triangle = SimulatedMap({"AA": ["BB", "CC", "DD"], "BB": ["AA", "CC"], "CC": ["AA", "BB"], "DD": ["AA"]})
        triangle.converge()
        triangle.crash("DD")
        costs = []
        while triangle.exchange():
            costs += [table.routes["DD"].cost for table in triangle.tables.values() if "DD" in table.routes]
            self.assertLess(len(costs), 100, "the count never ends")
        self.assertEqual(max(costs), INFINITY - 1)  # it did count all the way up...
        for table in triangle.tables.values():      # ...and then everybody gave up
            self.assertIsNone(table.next_hop("DD"))


class TestDefaultMap(unittest.TestCase):
    """The usage scenarios of the project"""

    def setUp(self):
        topology = Topology.load(DEFAULT_TOPOLOGY)
        self.map = SimulatedMap({c: topology.neighbours(c) for c in topology.country_ids})
        self.map.converge()

    def test_everybody_reaches_everybody(self):
        for country, table in self.map.tables.items():
            self.assertEqual(set(table.routes), set(self.map.tables) - {country})

    def test_portugal_to_austria_avoids_a_crashed_switzerland(self):
        self.assertEqual(self.map.path("PT", "AT"), ["PT", "ES", "FR", "CH", "AT"])
        self.map.crash("CH")
        self.map.converge()
        self.assertEqual(self.map.path("PT", "AT"), ["PT", "ES", "FR", "DE", "AT"])

    def test_portugal_is_isolated_without_spain(self):
        self.map.crash("ES")
        self.map.converge()
        self.assertEqual(self.map.tables["PT"].routes, {})
        self.assertEqual(set(self.map.tables["FR"].routes), {"AT", "BE", "CH", "DE", "IT", "LU", "NL"})


if __name__ == "__main__":
    unittest.main()
