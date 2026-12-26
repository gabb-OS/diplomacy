"""Integration tests: real nodes on real localhost sockets, inside one event loop."""

import asyncio
import json
import os
import signal
import sys
import tempfile
import unittest
from pathlib import Path

from diplomacy.messages import Hello
from diplomacy.model import Country, Topology
from diplomacy.node import CountryNode
from diplomacy.remote import Address
from diplomacy.remote.presentation import deserialize, serialize
from diplomacy.remote.tcp import Client, Connection, Server

# tiny heartbeat settings, so that failure detection tests run fast
PERIOD = 0.5
TIMEOUT = 1.0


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


async def holds_for(condition, duration: float) -> bool:
    """True if the condition stays true for the whole duration"""
    loop = asyncio.get_running_loop()
    end = loop.time() + duration
    while loop.time() < end:
        if not condition():
            return False
        await asyncio.sleep(0.05)
    return True


def fast_node(country_id: str, topology: Topology) -> CountryNode:
    return CountryNode(country_id, topology, heartbeat_period=PERIOD, heartbeat_timeout=TIMEOUT)


async def silent_neighbour(node: CountryNode, pretends_to_be: str) -> Client:
    """A fake neighbour that greets the node and then never sends anything again,
    as a frozen process (or one behind a silently cut link) would."""
    async def ignore(*_):
        pass  # having a callback makes the client notice when the node closes the link
    async with asyncio.timeout(2):
        while True:  # the node may not be listening yet
            try:
                client = await Client.connect(node.address_of(node.id), callback=ignore)
                break
            except OSError:
                await asyncio.sleep(0.05)
    await client.send(serialize(Hello(sender=pretends_to_be, name="Fake")))
    return client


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



class TestFailureDetection(unittest.IsolatedAsyncioTestCase):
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

    async def test_heartbeats_keep_idle_neighbours_up(self):
        topology = line_topology(18501)
        aa, bb = self.start(fast_node("AA", topology)), self.start(fast_node("BB", topology))
        await wait_until(lambda: "BB" in aa.relations and "AA" in bb.relations)
        # nothing but heartbeats flows, for several timeouts: nobody gets suspected
        self.assertTrue(await holds_for(lambda: "BB" in aa.relations and "AA" in bb.relations,
                                        duration=4 * TIMEOUT))

    async def test_silent_neighbour_is_suspected_and_its_link_closed(self):
        topology = line_topology(18601)
        aa = self.start(fast_node("AA", topology))
        fake_bb = await silent_neighbour(aa, pretends_to_be="BB")
        self.addAsyncCleanup(fake_bb.close)
        await wait_until(lambda: "BB" in aa.relations)
        with self.assertLogs(aa.log, "WARNING") as logs:
            await wait_until(lambda: "BB" not in aa.relations, timeout=4 * TIMEOUT)
            await wait_until(lambda: fake_bb.closed, timeout=1)
        self.assertTrue(any("silent" in line for line in logs.output), logs.output)

    async def test_suspected_neighbour_is_redialled(self):
        topology = line_topology(18801)
        # fake BB, part 1: it listens on BB's port and collects the links on which AA greets it
        greeted: asyncio.Queue[Connection] = asyncio.Queue()
        accepted: list[Connection] = []

        async def on_message(event, payload, connection, error):
            if event == "message" and isinstance(deserialize(payload), Hello):
                await greeted.put(connection)

        async def on_connect(event, connection, address, error):
            if event == "connect":
                accepted.append(connection)
                connection.callback = on_message

        async def close_accepted():
            for connection in accepted:
                await connection.close()

        fake_bb_server = Server(topology.country("BB").port, callback=on_connect, host="127.0.0.1")
        await fake_bb_server.start()
        self.addAsyncCleanup(fake_bb_server.close)
        self.addAsyncCleanup(close_accepted)

        aa = self.start(fast_node("AA", topology))
        first_link = await asyncio.wait_for(greeted.get(), timeout=2)  # AA dialled BB and greeted it
        # fake BB, part 2: it greets AA, then never speaks again
        fake_bb = await silent_neighbour(aa, pretends_to_be="BB")
        self.addAsyncCleanup(fake_bb.close)
        await wait_until(lambda: "BB" in aa.relations)

        # suspecting BB, AA closes its outgoing link too, and dials BB again
        await wait_until(lambda: first_link.closed, timeout=4 * TIMEOUT)
        second_link = await asyncio.wait_for(greeted.get(), timeout=2)
        self.assertIsNot(first_link, second_link)

    async def test_newer_link_from_a_neighbour_replaces_the_stale_one(self):
        topology = line_topology(18901)
        aa = self.start(fast_node("AA", topology))
        old_bb = await silent_neighbour(aa, pretends_to_be="BB")
        self.addAsyncCleanup(old_bb.close)
        await wait_until(lambda: "BB" in aa.relations)
        # BB dials again (e.g. it restarted) while its old link is still open at AA
        with self.assertNoLogs(aa.log, "WARNING"):  # replacing a link is not losing the neighbour
            new_bb = await silent_neighbour(aa, pretends_to_be="BB")
            self.addAsyncCleanup(new_bb.close)
            await wait_until(lambda: old_bb.closed, timeout=TIMEOUT / 2)
        self.assertIn("BB", aa.relations)
        self.assertFalse(new_bb.closed)


@unittest.skipUnless(hasattr(signal, "SIGSTOP"), "needs POSIX signals to freeze a process")
class TestFrozenProcess(unittest.IsolatedAsyncioTestCase):
    """The Ctrl+Z scenario, for real: BB runs as a separate OS process and gets frozen with SIGSTOP.
    A frozen process keeps its sockets open (its kernel still answers for it), so no 'close' ever
    reaches AA: only the missing heartbeats can reveal it."""

    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.topology_file = Path(directory.name) / "pair.json"
        self.topology_file.write_text(json.dumps({
            "countries": {"AA": {"name": "Alpha", "port": 19001}, "BB": {"name": "Beta", "port": 19002}},
            "borders": [["AA", "BB"]],
        }))
        self.aa = fast_node("AA", Topology.load(self.topology_file))
        self.aa_task = asyncio.create_task(self.aa.run())

    async def asyncTearDown(self):
        self.aa.stop()
        await self.aa_task

    async def start_process(self, country_id: str) -> asyncio.subprocess.Process:
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "diplomacy", country_id, "--topology", str(self.topology_file),
            "--heartbeat-period", str(PERIOD), "--heartbeat-timeout", str(TIMEOUT),
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)

        async def kill():
            if process.returncode is None:
                process.send_signal(signal.SIGCONT)  # a stopped process would not handle SIGTERM
                process.terminate()
                await process.wait()
        self.addAsyncCleanup(kill)
        return process

    async def test_frozen_neighbour_is_suspected_and_comes_back(self):
        bb = await self.start_process("BB")
        await wait_until(lambda: "BB" in self.aa.relations, timeout=10)

        bb.send_signal(signal.SIGSTOP)  # Ctrl+Z
        with self.assertLogs(self.aa.log, "WARNING") as logs:
            await wait_until(lambda: "BB" not in self.aa.relations, timeout=3 * TIMEOUT)
        # detected by the silence, not by a closed connection
        self.assertTrue(any("silent" in line for line in logs.output), logs.output)

        bb.send_signal(signal.SIGCONT)  # fg
        await wait_until(lambda: "BB" in self.aa.relations, timeout=3 * TIMEOUT)


class TestHeartbeatSettings(unittest.TestCase):
    topology = line_topology(18701)

    def test_timeout_must_be_longer_than_period(self):
        for period, timeout in [(1.0, 1.0), (1.0, 0.5), (0.0, 1.0)]:
            with self.subTest(period=period, timeout=timeout), self.assertRaises(ValueError):
                CountryNode("AA", self.topology, heartbeat_period=period, heartbeat_timeout=timeout)


if __name__ == "__main__":
    unittest.main()
