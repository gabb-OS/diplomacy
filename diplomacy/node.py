"""
Connection model, for each neighbour N:

    self    ==  outgoing ==>    N    used by self ONLY to send to N
    self    <== incoming ==     N    used by self ONLY to receive from N

Every border is backed by two TCP connections - one per direction
Each node dials all its neighbours (similar to lab3)

Failure detection (heartbeat + timeout):
- every `heartbeat_period` seconds, a node sends a Heartbeat on each outgoing link,
  so a healthy link is never silent for long;
- incoming links have a receive timeout of `heartbeat_timeout` seconds: a neighbour that
  sends nothing for that long is suspected, i.e. its link is closed and it leaves `relations`;
- losing a neighbour (suspected or crashed) tears down the whole border: our outgoing link
  to it is closed too and redialled, so the border is rebuilt when the neighbour is back

Routing (distance-vector, the logic is in routing.py):
- a border is *open* when both its links are up: only then the neighbour is used in our routes;
- whenever our routes change we send our whole vector to every neighbour with an open border;
- we send it again `route_refresh` seconds after the last time we SENT it, even if nothing changed.

Forwarding (best effort, like IP):
- a Data message is handed over from neighbour to neighbour, each one choosing the next hop from its own routes;
- a country that cannot hand it over drops it and logs why, but does not tell the source.
"""

from __future__ import annotations

import asyncio
from collections.abc import Coroutine
from dataclasses import replace

from diplomacy import Settings
from diplomacy.log import logger, setup_logging
from diplomacy.messages import Data, Heartbeat, Hello, Message, RouteVector
from diplomacy.model import Topology
from diplomacy.remote import Address
from diplomacy.remote.presentation import deserialize, serialize
from diplomacy.remote.tcp import Client, Connection, Server
from diplomacy.routing import INFINITY, RoutingTable

CONNECT_TIMEOUT = 2.0          # seconds to wait for a single connection attempt
RECONNECT_INITIAL_DELAY = 0.5  # first back-off delay when a neighbour is unreachable
RECONNECT_MAX_DELAY = 2.0      # back-off cap: a restarted neighbour is back in our routes within this time
ROUTE_REFRESH = 5.0            # seconds after which an unchanged vector is sent again
INITIAL_TTL = INFINITY         # borders a message may cross: every valid route is shorter than this
ROUTE_POLLING = 0.1            # seconds between two checks, while waiting for the first route to a country
ROUTES_SETTLED = 0.5           # seconds without changes after which our routes are logged


class CountryNode:
    def __init__(self, country_id: str, topology: Topology, host: str = "127.0.0.1",
                 heartbeat_period: float = Settings.heartbeat_period,
                 heartbeat_timeout: float = Settings.heartbeat_timeout,
                 route_refresh: float = ROUTE_REFRESH):
        if heartbeat_period <= 0 or heartbeat_timeout <= heartbeat_period:
            raise ValueError("Heartbeat timeout must be longer than the (positive) heartbeat period")
        self.heartbeat_period = heartbeat_period
        self.heartbeat_timeout = heartbeat_timeout
        self.route_refresh = route_refresh
        self.topology = topology
        self.country = topology.country(country_id)
        self.neighbours = topology.neighbours(country_id)
        self.log = logger.getChild(country_id)

        # Local view of the world ie neighbours that greeted us and have not been silent since
        self.relations: set[str] = set()
        self.routing = RoutingTable(country_id)
        self.__must_advertise = asyncio.Event()  # set when the neighbours have to be told our vector
        self.__routes_report: asyncio.Task | None = None
        self.inbox: list[Data] = []  # messages delivered to us, with the whole path they followed

        # a link on which nothing arrives for heartbeat_timeout seconds is closed by the transport
        self.server = Server(self.country.port, callback=self.__on_server_event, host=host,
                             receive_timeout=heartbeat_timeout)
        self.__outgoing: dict[str, Client] = {}               # neighbour -> link we send on
        self.__incoming: dict[Connection, str | None] = {}    # link we receive on -> neighbour (once known)
        self.__tasks: set[asyncio.Task] = set()
        self.__stop_requested = asyncio.Event()
        self.__closing = False

    @property
    def id(self) -> str:
        return self.country.id

    def address_of(self, country_id: str) -> Address:
        # In local: port address of each country
        return Address.localhost(self.topology.country(country_id).port)

    # LIFECYCLE ------------------------------------------------------------------

    async def run(self) -> None:
        """Runs the node until stop() is called or the task is cancelled."""
        await self.server.start()
        try:
            for neighbour in self.neighbours:
                self.__spawn(self.__connect_to(neighbour), name=f"{self.id}->{neighbour}")
            self.__spawn(self.__send_heartbeats(), name=f"{self.id}-heartbeats")
            self.__spawn(self.__advertise_routes(), name=f"{self.id}-routes")
            await self.__stop_requested.wait()
        finally:
            await self.__shutdown()

    def stop(self) -> None:
        self.__stop_requested.set()

    async def __shutdown(self) -> None:
        self.__closing = True
        await self.server.close()
        tasks = list(self.__tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for connection in [*self.__outgoing.values(), *self.__incoming]:
            await connection.close()  # peers will see their end of the link closing
        self.log.info("%s has shut down", self.country.name)

    def __spawn(self, coro: Coroutine, name: str) -> asyncio.Task:
        """Starts a background activity, keeping a reference to it
        (asyncio only keeps weak references to tasks) and logging crashes."""
        task = asyncio.create_task(coro, name=name)
        self.__tasks.add(task)
        task.add_done_callback(self.__on_task_done)
        return task

    def __on_task_done(self, task: asyncio.Task) -> None:
        self.__tasks.discard(task)
        if not task.cancelled() and task.exception() is not None:
            self.log.error("Task %s crashed", task.get_name(), exc_info=task.exception())

    # ------------------------------------------------------------------

    """ Trying the connection """
    async def __connect_to(self, neighbour: str) -> None:
        delay = RECONNECT_INITIAL_DELAY
        while True:
            try:
                client = await Client.connect(self.address_of(neighbour),
                                              callback=self.__on_outgoing_event,
                                              timeout=CONNECT_TIMEOUT)
                break
            except OSError:
                self.log.debug("%s not reachable yet, retrying in %.1fs", neighbour, delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, RECONNECT_MAX_DELAY)
        self.__outgoing[neighbour] = client
        await self.send(neighbour, Hello(sender=self.id, name=self.country.name))
        self.__update_border(neighbour)

    async def send(self, neighbour: str, message: Message) -> None:
        """Sends a message to an adjacent country."""
        client = self.__outgoing.get(neighbour)
        if client is None:
            raise ConnectionError(f"{self.id} has no open link to {neighbour}")
        await client.send(serialize(message))

    async def __send_heartbeats(self) -> None:
        while True:
            await asyncio.sleep(self.heartbeat_period)
            # in parallel: a neighbour that does not drain its socket must not delay the others
            await asyncio.gather(*(self.__try_send(n, Heartbeat(sender=self.id)) for n in list(self.__outgoing)))

    async def __try_send(self, neighbour: str, message: Message) -> bool:
        """Best effort: a neighbour that does not read can block us for one heartbeat period at most.
        True if the message was handed to the link, which does not mean that the neighbour has read it."""
        try:
            async with asyncio.timeout(self.heartbeat_period):
                await self.send(neighbour, message)
            return True
        except (OSError, ValueError) as e:  # link closed, not drained in time (TimeoutError), or message too large
            self.log.debug("%s to %s not sent: %r", type(message).__name__, neighbour, e)
            return False

    async def __on_outgoing_event(self, event: str, payload: str | None,
                                  connection: Connection, error: Exception | None) -> None:
        neighbour = next((n for n, c in self.__outgoing.items() if c is connection), None)
        match event:
            case "close":
                if neighbour is not None:
                    del self.__outgoing[neighbour]
                    if not self.__closing:
                        self.__update_border(neighbour)
                        self.log.debug("Link to %s closed, trying to re-establish it", neighbour)
                        self.__spawn(self.__connect_to(neighbour), name=f"{self.id}->{neighbour}")
            case "error":
                self.log.warning("Error on link to %s: %s", neighbour, error)
            case "message":
                self.log.warning("Unexpected message on outgoing link to %s", neighbour)

    # ------------------------------------------------------------------ incoming side

    async def __on_server_event(self, event: str, connection: Connection | None,
                                address: Address | None, error: Exception | None) -> None:
        match event:
            case "listen":
                self.log.info("%s is up on %s, neighbours: %s",
                              self.country.name, address, ", ".join(self.neighbours))
            case "connect":
                assert connection is not None
                self.__incoming[connection] = None  # we will know who it is from its first message
                connection.callback = self.__on_incoming_event
            case "stop":
                self.log.debug("Stopped listening for new connections")
            case "error":
                self.log.error("Error while accepting a connection: %s", error)

    async def __on_incoming_event(self, event: str, payload: str | None,
                                  connection: Connection, error: Exception | None) -> None:
        match event:
            case "message":
                assert payload is not None
                await self.__on_message(payload, connection)
            case "close":
                peer = self.__incoming.pop(connection, None)
                if peer is not None and peer in self.relations:
                    self.relations.discard(peer)
                    if not self.__closing:  # don't report links we are closing ourselves
                        self.log.warning("Lost contact with %s", peer)
                        self.__update_border(peer)
                        await self.__tear_down_border(peer)
            case "error":
                who = self.__incoming.get(connection) or connection.remote_address
                if isinstance(error, TimeoutError):
                    self.log.warning("%s has been silent for %.1fs, suspecting it", who, self.heartbeat_timeout)
                else:
                    self.log.warning("Error on link from %s: %s", who, error)

    async def __tear_down_border(self, neighbour: str) -> None:
        """A lost neighbour is treated as crashed in both directions: we also close our link towards it
        and __on_outgoing_event redials it until the neighbour is back. 
        The neighbour, if alive, sees the close and loses contact with us too."""
        outgoing = self.__outgoing.get(neighbour)
        if outgoing is not None:
            await outgoing.close()

    async def __on_message(self, payload: str, connection: Connection) -> None:
        try:
            message = deserialize(payload)
            if not isinstance(message, Message):
                raise TypeError(f"Expected a Message, got {type(message).__name__}")
        except Exception as e:
            self.log.warning("Malformed message from %s, dropping the link: %s",
                             connection.remote_address, e)
            await connection.close()
            return
        if message.sender not in self.neighbours:
            self.log.warning("Refusing message from non-neighbour %s", message.sender)
            await connection.close()
            return
        peer = self.__incoming.get(connection)
        if peer is None:
            await self.__identify(connection, message.sender)
        elif peer != message.sender:
            self.log.warning("%s suddenly claims to be %s, dropping the link", peer, message.sender)
            await connection.close()
            return
        await self.__dispatch(message)

    async def __identify(self, connection: Connection, neighbour: str) -> None:
        """Binds a new incoming link to the neighbour that sent its first message.
        Eventual old link is closed silently"""
        stale = [link for link, peer in self.__incoming.items() if peer == neighbour]
        self.__incoming[connection] = neighbour
        for link in stale:
            self.__incoming[link] = None  # no longer the neighbour's link: its 'close' is not a loss
            self.log.debug("%s dialled us again, closing its previous link", neighbour)
            await link.close()

    async def __dispatch(self, message: Message) -> None:
        match message:
            case Hello():
                await self.__on_hello(message)
            case Heartbeat():
                pass  # its arrival has already restarted the link's receive timeout
            case RouteVector():
                self.__on_routes(self.routing.update(message.sender, message.costs))
            case Data():
                await self.__on_data(message)
            case _:
                self.log.warning("No handler for %s", type(message).__name__)

    # HANDLERS ------------------------------------------------------------------

    async def __on_hello(self, message: Hello) -> None:
        self.relations.add(message.sender)
        self.log.info("Diplomatic relations established with %s (%d/%d neighbours)",
                      message.name, len(self.relations), len(self.neighbours))
        self.__update_border(message.sender)
        self.__must_advertise.set()  # who greets us knows nothing of our routes

    # ROUTING -------------------------------------------------------------------

    def __update_border(self, neighbour: str) -> None:
        """To be called whenever one of the two links of a border goes up or down. The border is open, and
        the neighbour usable as a next hop, only if the communication is two-sided and the neighbour is in our relations"""
        if neighbour in self.relations and neighbour in self.__outgoing:
            self.__on_routes(self.routing.neighbour_up(neighbour))
        else:
            self.__on_routes(self.routing.neighbour_down(neighbour))

    def __on_routes(self, changed: bool) -> None:
        if not changed:
            return
        self.__must_advertise.set()
        self.log.debug("Routes changed: %s", self.routing.routes)
        if self.__routes_report is not None:
            self.__routes_report.cancel()  # still changing: start waiting again
        self.__routes_report = self.__spawn(self.__report_routes(), name=f"{self.id}-routes-report")

    async def __report_routes(self) -> None:
        """Logs our routes once they stop changing: after a crash the count-to-infinity
        changes them tens of times within a few milliseconds."""
        await asyncio.sleep(ROUTES_SETTLED)
        routes = self.routing.routes
        if not routes:
            self.log.warning("No country is reachable: %s is isolated", self.country.name)
            return
        self.log.info("%d countries reachable: %s", len(routes), ", ".join(
            f"{destination} via {route.next_hop} ({route.cost})" for destination, route in sorted(routes.items())))

    async def __advertise_routes(self) -> None:
        """The only task that sends vectors: changes that happen close together become a single vector."""
        while True:
            try:
                async with asyncio.timeout(self.route_refresh):  # restarts after each time we send
                    await self.__must_advertise.wait()
            except TimeoutError:
                pass  # nothing changed for a while: auto refresh 
            self.__must_advertise.clear()
            open_borders = [n for n in self.__outgoing if n in self.relations]
            await asyncio.gather(*(
                self.__try_send(n, RouteVector(sender=self.id, costs=self.routing.vector_for(n)))
                for n in open_borders))

    # FORWARDING ----------------------------------------------------------------

    async def send_data(self, destination: str, payload: str) -> bool:
        """Sends a text to any country. 
        False: did not leave (e.g. no route).
        True: it was handed to the first neighbour (not necessarily meaning DELIVERED)"""
        return await self.__forward(Data(sender=self.id, src=self.id, dst=destination, payload=payload,
                                         ttl=INITIAL_TTL, path=(self.id,)))

    def start_sending(self, destination: str, payload: str, every: float | None = None) -> None:
        """Sends a text as soon as there is a route to the destination, then again every `every` seconds."""
        self.topology.country(destination)  # raises an error if it does not exist: we would wait forever
        self.__spawn(self.__keep_sending(destination, payload, every), name=f"{self.id}-sending")

    async def __keep_sending(self, destination: str, payload: str, every: float | None) -> None:
        self.log.info("Waiting for a route to %s", destination)
        while self.routing.next_hop(destination) is None:
            await asyncio.sleep(ROUTE_POLLING)
        while True:
            next_hop = self.routing.next_hop(destination)
            if await self.send_data(destination, payload):
                self.log.info("Message to %s handed to %s: %s", destination, next_hop, payload)
            if every is None:
                break
            await asyncio.sleep(every)

    async def __on_data(self, message: Data) -> None:
        # messages are immutable: at every hop we build a new one
        message = replace(message, sender=self.id, ttl=message.ttl - 1, path=(*message.path, self.id))
        if message.dst == self.id:
            self.inbox.append(message)
            self.log.info("Message from %s: %s (path: %s)", message.src, message.payload, " > ".join(message.path))
        elif message.ttl <= 0:
            self.__drop(message, "TTL expired")
        else:
            await self.__forward(message)

    async def __forward(self, message: Data) -> bool:
        next_hop = self.routing.next_hop(message.dst)
        if next_hop is None:
            self.__drop(message, "no route")
            return False
        self.log.debug("Message from %s to %s: handing it to %s", message.src, message.dst, next_hop)
        if not await self.__try_send(next_hop, message):
            self.__drop(message, f"could not hand it to {next_hop}")
            return False
        return True

    def __drop(self, message: Data, reason: str) -> None:
        self.log.warning("Message from %s to %s dropped, %s (path: %s)",
                         message.src, message.dst, reason, " > ".join(message.path))


def main(settings: Settings) -> None:
    setup_logging(settings.log_level)
    assert settings.country is not None, "A country must be specified"
    node = CountryNode(settings.country, Topology.load(settings.topology), host=settings.host,
                       heartbeat_period=settings.heartbeat_period,
                       heartbeat_timeout=settings.heartbeat_timeout)

    async def run() -> None:
        if settings.send is not None:
            node.start_sending(*settings.send, every=settings.send_every)
        await node.run()

    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass
