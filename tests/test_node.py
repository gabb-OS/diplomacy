"""Integration tests: real nodes on real localhost sockets, inside one event loop."""

import asyncio
import json
import os
import signal
import sys
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from diplomacy.messages import Data, Hello, Message, RouteVector
from diplomacy.model import Country, Topology
from diplomacy.node import CountryNode
from diplomacy.remote import Address
from diplomacy.remote.presentation import deserialize, serialize
from diplomacy.remote.tcp import MAX_MESSAGE_SIZE, Client, Connection, Server
from diplomacy.routing import Route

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


class NodeTestCase(unittest.IsolatedAsyncioTestCase):
    """Runs nodes in the event loop of the test, and stops them at the end."""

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


class TestDiplomaticRelations(NodeTestCase):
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



class TestFailureDetection(NodeTestCase):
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


class FakeNeighbour:
    """Plays a country by hand, on both links of a border: it records the vectors and the data the node
    sends to it, and sends to the node only what the test wants."""

    def __init__(self, country_id: str, topology: Topology):
        self.id = country_id
        self.vectors: list[dict[str, int]] = []
        self.data: list[Data] = []
        self.bounces = False
        self.__server = Server(topology.country(country_id).port, callback=self.__on_connect, host="127.0.0.1")
        self.__links: list[Connection] = []

    async def listen(self) -> None:
        await self.__server.start()

    async def greet(self, node: CountryNode) -> None:
        self.__client = await silent_neighbour(node, pretends_to_be=self.id)
        self.__links.append(self.__client)

    async def send(self, message: Message) -> None:
        await self.__client.send(serialize(message))

    async def send_vector(self, **costs: int) -> None:
        await self.send(RouteVector(sender=self.id, costs=costs))

    async def close(self) -> None:
        await self.__server.close()
        for link in self.__links:
            await link.close()

    async def __on_connect(self, event, connection, address, error) -> None:
        if event == "connect":
            self.__links.append(connection)
            connection.callback = self.__on_message

    async def __on_message(self, event, payload, connection, error) -> None:
        if event != "message":
            return
        match message := deserialize(payload):
            case RouteVector():
                self.vectors.append(message.costs)
            case Data():
                self.data.append(message)
                if self.bounces:
                    await self.send(replace(message, sender=self.id, ttl=message.ttl - 1,
                                            path=(*message.path, self.id)))


class TestRouting(NodeTestCase):
    async def test_far_country_is_learnt_through_a_neighbour(self):
        topology = line_topology(19101)
        aa, bb, cc = (self.start(CountryNode(c, topology)) for c in ("AA", "BB", "CC"))
        await wait_until(lambda: all(len(n.routing.routes) == 2 for n in (aa, bb, cc)))
        self.assertEqual(aa.routing.routes, {"BB": Route("BB", 1), "CC": Route("BB", 2)})
        self.assertEqual(cc.routing.routes, {"BB": Route("BB", 1), "AA": Route("BB", 2)})

    async def test_far_country_that_stops_becomes_unreachable(self):
        topology = line_topology(19201)
        aa, _, cc = (self.start(CountryNode(c, topology)) for c in ("AA", "BB", "CC"))
        await wait_until(lambda: aa.routing.next_hop("CC") == "BB")
        cc.stop()
        await wait_until(lambda: aa.routing.next_hop("CC") is None)  # AA has no link with CC: BB told it
        self.assertEqual(aa.routing.next_hop("BB"), "BB")

    async def test_ring_reroutes_around_a_crash_and_back(self):
        ids = ("AA", "BB", "CC", "DD")
        topology = Topology([Country(c, c, 19301 + i) for i, c in enumerate(ids)],
                            [("AA", "BB"), ("BB", "CC"), ("CC", "DD"), ("DD", "AA")])
        aa, bb, cc, dd = (self.start(CountryNode(c, topology)) for c in ids)
        await wait_until(lambda: all(len(n.routing.routes) == 3 for n in (aa, bb, cc, dd)))
        self.assertEqual(aa.routing.routes["CC"], Route("BB", 2))

        bb.stop()
        await wait_until(lambda: all(n.routing.next_hop("BB") is None for n in (aa, cc, dd)))
        await wait_until(lambda: aa.routing.routes["CC"] == Route("DD", 2))

        await self.tasks[1]  # BB is completely down
        new_bb = self.start(CountryNode("BB", topology))
        await wait_until(lambda: aa.routing.routes["CC"] == Route("BB", 2) and len(new_bb.routing.routes) == 3)

    async def test_neighbour_is_a_next_hop_only_when_we_can_also_send_to_it(self):
        topology = line_topology(19401)
        aa = self.start(CountryNode("AA", topology))
        bb = FakeNeighbour("BB", topology)
        self.addAsyncCleanup(bb.close)
        await bb.greet(aa)  # AA hears BB, but nobody listens on BB's port yet: AA has no link towards it
        await wait_until(lambda: "BB" in aa.relations)
        self.assertIsNone(aa.routing.next_hop("BB"))
        await bb.listen()
        await wait_until(lambda: aa.routing.next_hop("BB") == "BB")

    async def fake_border(self, base_port: int, route_refresh: float) -> tuple[CountryNode, FakeNeighbour]:
        """AA, a real node, with an open border with a fake BB that has received its first vector"""
        topology = line_topology(base_port)
        bb = FakeNeighbour("BB", topology)
        self.addAsyncCleanup(bb.close)
        await bb.listen()
        aa = self.start(CountryNode("AA", topology, route_refresh=route_refresh))
        await bb.greet(aa)
        await wait_until(lambda: aa.routing.next_hop("BB") == "BB" and bb.vectors)
        return aa, bb

    async def test_vector_is_sent_on_changes_only_until_the_refresh(self):
        aa, bb = await self.fake_border(19501, route_refresh=60)
        await bb.send_vector(BB=0, CC=1)
        await wait_until(lambda: aa.routing.routes.get("CC") == Route("BB", 2))
        # poisoned reverse, over the network: AA reaches CC through BB, so it does not offer itself to BB
        await wait_until(lambda: bb.vectors[-1] == {"AA": 0, "BB": 16, "CC": 16})
        sent = len(bb.vectors)
        await bb.send_vector(BB=0, CC=1)
        self.assertTrue(await holds_for(lambda: len(bb.vectors) == sent, duration=0.5))

    async def test_refresh_is_not_postponed_by_the_vectors_we_receive(self):
        aa, bb = await self.fake_border(19601, route_refresh=0.4)
        sent = len(bb.vectors)
        for _ in range(12):
            await bb.send_vector(BB=0)
            await asyncio.sleep(0.1)
        self.assertGreaterEqual(len(bb.vectors), sent + 2)
        self.assertEqual(bb.vectors[-1], bb.vectors[sent - 1])


class TestForwarding(NodeTestCase):
    async def test_message_crosses_the_countries_in_between(self):
        topology = line_topology(19701)
        aa, bb, cc = (self.start(CountryNode(c, topology)) for c in ("AA", "BB", "CC"))
        await wait_until(lambda: aa.routing.next_hop("CC") == "BB")
        self.assertTrue(await aa.send_data("CC", "hello"))
        await wait_until(lambda: cc.inbox)
        [message] = cc.inbox
        self.assertEqual((message.src, message.dst, message.payload), ("AA", "CC", "hello"))
        self.assertEqual(message.path, ("AA", "BB", "CC"))
        self.assertEqual(bb.inbox, [])  # BB only forwarded it

    async def test_message_takes_another_way_after_a_crash(self):
        ids = ("AA", "BB", "CC", "DD")
        topology = Topology([Country(c, c, 19801 + i) for i, c in enumerate(ids)],
                            [("AA", "BB"), ("BB", "CC"), ("CC", "DD"), ("DD", "AA")])
        aa, bb, cc, _ = (self.start(CountryNode(c, topology)) for c in ids)
        await wait_until(lambda: len(aa.routing.routes) == 3)
        await aa.send_data("CC", "before")
        await wait_until(lambda: len(cc.inbox) == 1)
        bb.stop()
        await wait_until(lambda: aa.routing.next_hop("CC") == "DD")
        await aa.send_data("CC", "after")
        await wait_until(lambda: len(cc.inbox) == 2)
        self.assertEqual([m.path for m in cc.inbox], [("AA", "BB", "CC"), ("AA", "DD", "CC")])

    async def test_source_knows_at_once_that_it_has_no_route(self):
        aa = self.start(CountryNode("AA", line_topology(19901)))  # nobody else is up
        with self.assertLogs(aa.log, "WARNING") as logs:
            self.assertFalse(await aa.send_data("CC", "hello"))
        self.assertIn("no route", logs.output[0])

    async def test_message_without_a_route_is_dropped_on_the_way(self):
        topology = line_topology(20001)
        aa = FakeNeighbour("AA", topology)
        self.addAsyncCleanup(aa.close)
        await aa.listen()
        bb = self.start(CountryNode("BB", topology))
        await aa.greet(bb)
        await wait_until(lambda: "AA" in bb.relations)
        with self.assertLogs(bb.log, "WARNING") as logs:  # AA still believes that BB reaches CC, which is down
            await aa.send(Data(sender="AA", src="AA", dst="CC", payload="hello", ttl=16, path=("AA",)))
            await wait_until(lambda: logs.output)
        self.assertIn("no route (path: AA > BB)", logs.output[0])
        self.assertEqual(aa.data, [])  # the source is not told

    async def test_ttl_stops_a_message_caught_in_a_loop(self):
        topology = line_topology(20101)
        bb = FakeNeighbour("BB", topology)
        self.addAsyncCleanup(bb.close)
        await bb.listen()
        aa = self.start(CountryNode("AA", topology))
        await bb.greet(aa)
        await wait_until(lambda: aa.routing.next_hop("BB") == "BB")
        await bb.send_vector(BB=0, CC=1)  # AA now believes that BB reaches CC...
        await wait_until(lambda: aa.routing.next_hop("CC") == "BB")
        bb.bounces = True  # ...while BB hands every message back to AA
        with self.assertLogs(aa.log, "WARNING") as logs:
            self.assertTrue(await aa.send_data("CC", "hello"))  # it did leave: AA cannot know more than this
            await wait_until(lambda: logs.output)
        self.assertIn("TTL expired", logs.output[0])
        self.assertEqual([m.ttl for m in bb.data], [16, 14, 12, 10, 8, 6, 4, 2])

    async def test_message_too_large_to_forward_does_not_break_the_border(self):
        topology = line_topology(20201)
        aa, bb, cc = (self.start(CountryNode(c, topology)) for c in ("AA", "BB", "CC"))
        await wait_until(lambda: aa.routing.next_hop("CC") == "BB")
        # as large as a frame can be when it leaves AA: at BB the path is longer, and it no longer fits
        empty = serialize(Data(sender="AA", src="AA", dst="CC", payload="", ttl=16, path=("AA",)))
        with self.assertLogs(bb.log, "WARNING") as logs:
            self.assertTrue(await aa.send_data("CC", "x" * (MAX_MESSAGE_SIZE - len(empty))))
            await wait_until(lambda: logs.output)
        self.assertIn("could not hand it to CC", logs.output[0])
        await aa.send_data("CC", "small")  # the borders are still open
        await wait_until(lambda: [m.payload for m in cc.inbox] == ["small"])

    async def test_neighbour_that_does_not_read_cannot_block_us(self):
        topology = line_topology(20301)
        writers: list[asyncio.StreamWriter] = []

        async def never_read(_, writer):
            writers.append(writer)

        server = await asyncio.start_server(never_read, "127.0.0.1", topology.country("BB").port)
        self.addCleanup(lambda: [writer.close() for writer in writers])
        self.addCleanup(server.close)
        aa = self.start(CountryNode("AA", topology, heartbeat_period=0.3, heartbeat_timeout=5))
        fake_bb = await silent_neighbour(aa, pretends_to_be="BB")
        self.addAsyncCleanup(fake_bb.close)
        await wait_until(lambda: aa.routing.next_hop("BB") == "BB")
        with self.assertLogs(aa.log, "WARNING") as logs:
            async with asyncio.timeout(4):  # the first ones fill the socket buffers, then AA gives up
                while await aa.send_data("BB", "x" * 500_000):
                    pass
        self.assertIn("could not hand it to BB", logs.output[0])


    async def test_start_sending_waits_for_a_route_then_sends_once(self):
        topology = line_topology(20401)
        aa = self.start(CountryNode("AA", topology))
        aa.start_sending("CC", "hello")  # nobody else is up yet
        _, cc = (self.start(CountryNode(c, topology)) for c in ("BB", "CC"))
        await wait_until(lambda: cc.inbox)
        self.assertTrue(await holds_for(lambda: len(cc.inbox) == 1, duration=0.5))

    async def test_start_sending_can_repeat(self):
        topology = line_topology(20501)
        aa, _, cc = (self.start(CountryNode(c, topology)) for c in ("AA", "BB", "CC"))
        aa.start_sending("CC", "hello", every=0.1)
        await wait_until(lambda: len(cc.inbox) >= 3)

    async def test_start_sending_refuses_an_unknown_country(self):
        aa = self.start(CountryNode("AA", line_topology(20601)))
        with self.assertRaises(ValueError):
            aa.start_sending("ZZ", "hello")


class ProcessTestCase(unittest.IsolatedAsyncioTestCase):
    """AA runs in the event loop of the test, its neighbour BB as a separate OS process."""
    base_port: int

    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.topology_file = Path(directory.name) / "pair.json"
        self.topology_file.write_text(json.dumps({
            "countries": {"AA": {"name": "Alpha", "port": self.base_port},
                          "BB": {"name": "Beta", "port": self.base_port + 1}},
            "borders": [["AA", "BB"]],
        }))
        self.aa = fast_node("AA", Topology.load(self.topology_file))
        self.aa_task = asyncio.create_task(self.aa.run())

    async def asyncTearDown(self):
        self.aa.stop()
        await self.aa_task

    async def start_process(self, country_id: str, *options: str) -> asyncio.subprocess.Process:
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "diplomacy", country_id, "--topology", str(self.topology_file),
            "--heartbeat-period", str(PERIOD), "--heartbeat-timeout", str(TIMEOUT), *options,
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)

        async def kill():
            if process.returncode is None:
                process.kill()  # unlike SIGTERM, it also works on a frozen process
                await process.wait()
        self.addAsyncCleanup(kill)
        return process


class TestCommandLine(ProcessTestCase):
    base_port = 20701

    async def test_send_option(self):
        await self.start_process("BB", "--send", "aa", "hello from BB")
        await wait_until(lambda: self.aa.inbox, timeout=10)
        self.assertEqual((self.aa.inbox[0].src, self.aa.inbox[0].payload), ("BB", "hello from BB"))

    async def test_every_option_is_refused_without_send(self):
        process = await self.start_process("BB", "--every", "2")
        self.assertEqual(await asyncio.wait_for(process.wait(), timeout=10), 2)  # 2 = wrong usage


@unittest.skipUnless(hasattr(signal, "SIGSTOP"), "needs POSIX signals to freeze a process")
class TestFrozenProcess(ProcessTestCase):
    """The Ctrl+Z scenario, for real: BB gets frozen with SIGSTOP.
    A frozen process keeps its sockets open (its kernel still answers for it), so no 'close' ever
    reaches AA: only the missing heartbeats can reveal it."""
    base_port = 19001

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
