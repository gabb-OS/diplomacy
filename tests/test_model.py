import unittest

from diplomacy import DEFAULT_TOPOLOGY
from diplomacy.model import Country, Topology


class TestDefaultMap(unittest.TestCase):
    def setUp(self):
        self.topology = Topology.load(DEFAULT_TOPOLOGY)

    def test_borders_are_symmetric(self):
        for a in self.topology.country_ids:
            for b in self.topology.neighbours(a):
                self.assertIn(a, self.topology.neighbours(b))

    def test_portugal_only_borders_spain(self):
        # This makes Spain a cut vertex: handy for the partition scenario.
        self.assertEqual(self.topology.neighbours("PT"), ["ES"])

    def test_map_is_connected(self):
        start = self.topology.country_ids[0]
        seen, frontier = {start}, [start]
        while frontier:
            for n in self.topology.neighbours(frontier.pop()):
                if n not in seen:
                    seen.add(n)
                    frontier.append(n)
        self.assertEqual(seen, set(self.topology.country_ids))


class TestValidation(unittest.TestCase):
    def test_unknown_country_in_border(self):
        with self.assertRaises(ValueError):
            Topology([Country("AA", "Alpha", 1)], [("AA", "ZZ")])

    def test_duplicate_ports(self):
        with self.assertRaises(ValueError):
            Topology([Country("AA", "Alpha", 1), Country("BB", "Beta", 1)], [])

    def test_self_border(self):
        with self.assertRaises(ValueError):
            Topology([Country("AA", "Alpha", 1)], [("AA", "AA")])

    def test_unknown_country_lookup(self):
        with self.assertRaises(ValueError):
            Topology([Country("AA", "Alpha", 1)], []).country("ZZ")


if __name__ == "__main__":
    unittest.main()
