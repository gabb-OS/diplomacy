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


if __name__ == "__main__":
    unittest.main()
