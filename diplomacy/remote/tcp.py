"""TCP transport: length-prefixed messages

Same design as lab3's with one difference: background activities are asyncio tasks instead of threads,
hence callbacks are coroutines (`async def`).
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

from diplomacy.log import logger
from diplomacy.remote import Address

HEADER_SIZE = 4              # length prefix: 32-bit unsigned
MAX_MESSAGE_SIZE = 1 << 20   # 1 mb: never read/allocate more than this per message

log = logger.getChild("tcp")

# callback(event, payload, connection, error)
ConnectionCallback = Callable[[str, "str | None", "Connection", "Exception | None"], Awaitable[None]]
# callback(event, connection, address, error)
ServerCallback = Callable[[str, "Connection | None", "Address | None", "Exception | None"], Awaitable[None]]


async def _ignore(*_) -> None:
    pass


async def tcp_send(writer: asyncio.StreamWriter, payload: bytes | str) -> int:
    if isinstance(payload, str):
        payload = payload.encode()
    if len(payload) > MAX_MESSAGE_SIZE:
        raise ValueError(f"Payload size must be at most {MAX_MESSAGE_SIZE} bytes")
    writer.write(len(payload).to_bytes(HEADER_SIZE, "big") + payload)
    await writer.drain()  # wait if the OS send buffer is full
    return len(payload)


async def tcp_receive(reader: asyncio.StreamReader) -> bytes | None:
    """Reads exactly one message, returns None if the remote closed the connection."""
    try:
        # readexactly(n) keeps reading until n bytes have arrived: unlike a single
        # sock.recv(n), it never returns half a message.
        length = int.from_bytes(await reader.readexactly(HEADER_SIZE), "big")
        if length > MAX_MESSAGE_SIZE:
            raise ValueError(f"Incoming message too large: {length} bytes")
        payload = await reader.readexactly(length)
    except asyncio.IncompleteReadError:
        return None
    return payload


class Connection:
    """A communication channel among 2 endpoints, for sending and asynchronously
    receiving messages via TCP.

    Generates events:
    - 'message': when a message is received
    - 'close': when the connection is closed, by either side
    - 'error': when an error occurs while communicating
      (including a TimeoutError, if no complete message arrives within `receive_timeout` seconds)

    `receive_timeout=None` means waiting forever, like a socket without timeout.
    """

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                 callback: ConnectionCallback | None = None, receive_timeout: float | None = None):
        self.__reader = reader
        self.__writer = writer
        self.receive_timeout = receive_timeout
        self.local_address = Address(*writer.get_extra_info("sockname")[:2])
        self.remote_address = Address(*writer.get_extra_info("peername")[:2])
        self.__notified_closed = False
        self.__callback = callback
        self.__receiver_task: asyncio.Task | None = None
        if self.__callback:
            self.__start_receiving()

    @property
    def callback(self) -> ConnectionCallback:
        return self.__callback or _ignore

    @callback.setter
    def callback(self, value: ConnectionCallback) -> None:
        if self.__callback:
            raise ValueError("Callback can only be set once")
        self.__callback = value
        self.__start_receiving()

    @property
    def closed(self) -> bool:
        return self.__writer.is_closing()

    async def send(self, message: str | bytes) -> None:
        size = await tcp_send(self.__writer, message)
        log.debug("Sent %d bytes to %s: %r", size, self.remote_address, message)

    async def close(self) -> None:
        self.__writer.close()
        if not self.__notified_closed:
            self.__notified_closed = True
            await self.on_event("close")

    def __start_receiving(self) -> None:
        self.__receiver_task = asyncio.create_task(self.__handle_incoming_messages())

    async def __handle_incoming_messages(self) -> None:
        try:
            while not self.closed:
                # the timeout covers the whole message, so a peer that sends half a frame and then goes silent cannot block us forever
                async with asyncio.timeout(self.receive_timeout):
                    payload = await tcp_receive(self.__reader)
                if payload is None:
                    break
                message = payload.decode()
                log.debug("Received from %s: %r", self.remote_address, message)
                await self.on_event("message", message)
        except Exception as e:
            if self.closed and isinstance(e, OSError):
                return  # silently ignore: the socket was closed (or reset) while reading
            await self.on_event("error", error=e)
        finally:
            await self.close()

    async def on_event(self, event: str, payload: str | None = None,
                       connection: Connection | None = None, error: Exception | None = None) -> None:
        await self.callback(event, payload, connection or self, error)


class Client(Connection):
    """A Connection established by connecting to a remote server."""

    @classmethod
    async def connect(cls, server_address: Address, callback: ConnectionCallback | None = None,
                      timeout: float | None = None) -> Client:
        async with asyncio.timeout(timeout):
            reader, writer = await asyncio.open_connection(*server_address.as_tuple())
        return cls(reader, writer, callback)


class Server:
    """Listens for incoming connections, creating a Connection for each of them.

    Generates events:
    - 'listen': when the server starts listening
    - 'connect': when a new connection is established (attach a callback to it to start receiving)
    - 'stop': when the server stops listening
    - 'error': when an error occurs while handling a connection

    Every accepted connection gets the server's `receive_timeout`.
    """

    def __init__(self, port: int, callback: ServerCallback | None = None, host: str = "0.0.0.0",
                 receive_timeout: float | None = None):
        self.__address = Address(host, port)
        self.__callback = callback
        self.__receive_timeout = receive_timeout
        self.__server: asyncio.Server | None = None

    @property
    def callback(self) -> ServerCallback:
        return self.__callback or _ignore

    @property
    def local_address(self) -> Address:
        if self.__server is None:
            return self.__address
        return Address(*self.__server.sockets[0].getsockname()[:2])

    async def start(self) -> None:
        self.__server = await asyncio.start_server(self.__handle_incoming_connection,
                                                   *self.__address.as_tuple())
        await self.on_event("listen", address=self.local_address)

    async def __handle_incoming_connection(self, reader: asyncio.StreamReader,
                                           writer: asyncio.StreamWriter) -> None:
        try:
            connection = Connection(reader, writer, receive_timeout=self.__receive_timeout)
            await self.on_event("connect", connection, connection.remote_address)
        except Exception as e:
            writer.close()
            await self.on_event("error", error=e)

    async def close(self) -> None:
        if self.__server is not None:
            self.__server.close()  # stop accepting: open connections are closed by their owners
            self.__server = None
            await self.on_event("stop")

    async def on_event(self, event: str, connection: Connection | None = None,
                       address: Address | None = None, error: Exception | None = None) -> None:
        await self.callback(event, connection, address, error)
