import asyncio
import unittest

from diplomacy.remote import Address
from diplomacy.remote.tcp import HEADER_SIZE, MAX_MESSAGE_SIZE, Client, Connection, Server, tcp_receive


def frame(payload: bytes) -> bytes:
    return len(payload).to_bytes(HEADER_SIZE, "big") + payload


def reader_with(data: bytes) -> asyncio.StreamReader:
    reader = asyncio.StreamReader()
    reader.feed_data(data)
    reader.feed_eof()
    return reader


class TestFraming(unittest.IsolatedAsyncioTestCase):
    async def test_two_messages_in_one_chunk(self):
        # TCP may deliver several messages in a single read: the length prefix splits them.
        reader = reader_with(frame(b"Hello") + frame(b"World"))
        self.assertEqual(await tcp_receive(reader), b"Hello")
        self.assertEqual(await tcp_receive(reader), b"World")
        self.assertIsNone(await tcp_receive(reader))

    async def test_truncated_message_means_connection_closed(self):
        self.assertIsNone(await tcp_receive(reader_with(frame(b"Hello")[:-2])))

    async def test_oversized_message_is_rejected(self):
        with self.assertRaises(ValueError):
            await tcp_receive(reader_with((MAX_MESSAGE_SIZE + 1).to_bytes(HEADER_SIZE, "big")))


class TestClientAndServer(unittest.IsolatedAsyncioTestCase):
    TEST_PORT = 54321
    server_address = Address.localhost(TEST_PORT)

    async def asyncSetUp(self):
        self.events: asyncio.Queue = asyncio.Queue()
        self.server_side: Connection | None = None
        self.server = Server(self.TEST_PORT, callback=self.on_server_event, host="127.0.0.1")
        await self.server.start()

    async def asyncTearDown(self):
        await self.server.close()
        if self.server_side is not None:
            await self.server_side.close()

    def recorder(self, side: str):
        async def callback(event, payload, connection, error):
            await self.events.put((side, event, payload))
        return callback

    async def on_server_event(self, event, connection, address, error):
        if event == "connect":
            self.server_side = connection
            connection.callback = self.recorder("server")

    async def next_event(self, side: str, event: str):
        async with asyncio.timeout(2):
            while True:
                s, e, payload = await self.events.get()
                if (s, e) == (side, event):
                    return payload

    async def test_server_is_listening(self):
        self.assertEqual(self.server.local_address, self.server_address)

    async def test_messages_flow_both_ways(self):
        client = await Client.connect(self.server_address, callback=self.recorder("client"))
        await client.send("Hello")
        self.assertEqual(await self.next_event("server", "message"), "Hello")
        assert self.server_side is not None
        await self.server_side.send("World")
        self.assertEqual(await self.next_event("client", "message"), "World")
        await client.close()

    async def test_close_is_noticed_by_the_other_side(self):
        client = await Client.connect(self.server_address, callback=self.recorder("client"))
        await client.send("Bye")
        await self.next_event("server", "message")
        await client.close()
        await self.next_event("server", "close")

    async def test_connecting_to_nobody_fails(self):
        with self.assertRaises(OSError):
            await Client.connect(Address.localhost(self.TEST_PORT + 1), timeout=1)


class TestReceiveTimeout(unittest.IsolatedAsyncioTestCase):
    """A link on which no complete message arrives in time is closed, as a lab3 socket
    with a timeout would be: the receiver sees 'error' (TimeoutError), then 'close'."""

    TEST_PORT = 54331
    TIMEOUT = 0.2
    server_address = Address.localhost(TEST_PORT)

    async def asyncSetUp(self):
        self.events: asyncio.Queue = asyncio.Queue()
        self.server_side: Connection | None = None
        self.server = Server(self.TEST_PORT, callback=self.on_server_event, host="127.0.0.1",
                             receive_timeout=self.TIMEOUT)
        await self.server.start()

    async def asyncTearDown(self):
        await self.server.close()
        if self.server_side is not None:
            await self.server_side.close()

    async def on_server_event(self, event, connection, address, error):
        if event == "connect":
            self.server_side = connection
            connection.callback = self.on_connection_event

    async def on_connection_event(self, event, payload, connection, error):
        await self.events.put((event, payload, error))

    async def events_until_close(self) -> list:
        events: list = []
        async with asyncio.timeout(2):
            while not events or events[-1][0] != "close":
                events.append(await self.events.get())
        return events

    def assertTimedOut(self, events: list) -> None:
        self.assertEqual([event for event, _, _ in events], ["error", "close"])
        self.assertIsInstance(events[0][2], TimeoutError)

    async def test_silent_peer_is_disconnected(self):
        loop = asyncio.get_running_loop()
        started = loop.time()
        client = await Client.connect(self.server_address)  # connects, then says nothing
        self.assertTimedOut(await self.events_until_close())
        self.assertGreaterEqual(loop.time() - started, self.TIMEOUT)
        await client.close()

    async def test_half_sent_frame_does_not_block_the_receiver(self):
        _, writer = await asyncio.open_connection(*self.server_address.as_tuple())
        writer.write(frame(b"Hello")[:-2])  # the header announces 5 bytes, only 3 arrive
        await writer.drain()
        self.assertTimedOut(await self.events_until_close())
        writer.close()

    async def test_timeout_applies_between_messages_not_to_the_whole_link(self):
        client = await Client.connect(self.server_address)
        for i in range(10):  # 10 * TIMEOUT/4 > TIMEOUT overall, but every gap is shorter
            await client.send(f"tick {i}")
            await asyncio.sleep(self.TIMEOUT / 4)
        await client.close()
        events = await self.events_until_close()
        self.assertEqual([event for event, _, _ in events], ["message"] * 10 + ["close"])


if __name__ == "__main__":
    unittest.main()
