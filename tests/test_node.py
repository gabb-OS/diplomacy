"""Integration tests: real nodes on real localhost sockets, inside one event loop."""

import asyncio
import unittest

from diplomacy.model import Country, Topology
from diplomacy.node import CountryNode


def line_topology(base_port: int) -> Topology:
    """AA - BB - CC : AA and CC are not neighbours."""
    return Topology(
        [Country("AA", "Alpha", base_port), Country("BB", "Beta", base_port + 1),
         Country("CC", "Gamma", base_port + 2)],
        [("AA", "BB"), ("BB", "CC")],
    )


async def wait_until(condition, timeout: float = 5.0) -> None:
    async with asyncio.timeout(timeout):
        while not condition():
            await asyncio.sleep(0.05)


class TestDiplomaticRelations(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.nodes: list[CountryNode] = []
        self.tasks: list[asyncio.Task] = []

    async def asyncTearDown(self):
        for node in self.nodes:
            node.stop()
        await asyncio.gather(*self.tasks)

    def start(self, node: CountryNode) -> CountryNode:
        self.nodes.append(node)
        self.tasks.append(asyncio.create_task(node.run()))
        return node

    async def test_neighbours_and_only_neighbours_greet_each_other(self):
        topology = line_topology(18101)
        aa, bb, cc = (self.start(CountryNode(c, topology)) for c in ("AA", "BB", "CC"))
        await wait_until(lambda: all(n.relations == set(n.neighbours) for n in (aa, bb, cc)))
        self.assertEqual(aa.relations, {"BB"})
        self.assertEqual(bb.relations, {"AA", "CC"})
        self.assertEqual(cc.relations, {"BB"})

    async def test_late_neighbour_is_reached_by_retrying(self):
        topology = line_topology(18201)
        aa = self.start(CountryNode("AA", topology))
        await asyncio.sleep(0.8)  # BB is still down: AA keeps retrying
        bb = self.start(CountryNode("BB", topology))
        await wait_until(lambda: "BB" in aa.relations and "AA" in bb.relations)

    async def test_stopped_neighbour_is_noticed(self):
        topology = line_topology(18301)
        aa, bb = self.start(CountryNode("AA", topology)), self.start(CountryNode("BB", topology))
        await wait_until(lambda: "BB" in aa.relations)
        bb.stop()
        await wait_until(lambda: "BB" not in aa.relations)

    async def test_restarted_neighbour_resumes_relations(self):
        topology = line_topology(18401)
        aa, bb = self.start(CountryNode("AA", topology)), self.start(CountryNode("BB", topology))
        await wait_until(lambda: "BB" in aa.relations)
        bb.stop()
        await self.tasks[-1]  # BB is completely down
        await wait_until(lambda: "BB" not in aa.relations)
        new_bb = self.start(CountryNode("BB", topology))
        await wait_until(lambda: "BB" in aa.relations and "AA" in new_bb.relations, timeout=10)


if __name__ == "__main__":
    unittest.main()
