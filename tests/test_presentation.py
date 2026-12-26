import json
import unittest

from diplomacy.messages import Data, Heartbeat, Hello, RouteVector
from diplomacy.remote.presentation import deserialize, serialize


class TestPresentation(unittest.TestCase):
    hello = Hello(sender="FR", name="France")
    heartbeat = Heartbeat(sender="FR")
    vector = RouteVector(sender="CH", costs={"CH": 0, "AT": 1, "FR": 16})
    data = Data(sender="FR", src="PT", dst="AT", payload="perché no?", ttl=14, path=("PT", "ES", "FR"))

    def test_hello_is_serialized_as_plain_json(self):
        self.assertEqual(json.loads(serialize(self.hello)),
                         {"$type": "Hello", "sender": "FR", "name": "France"})

    def test_heartbeat_carries_only_the_sender(self):
        self.assertEqual(json.loads(serialize(self.heartbeat)),
                         {"$type": "Heartbeat", "sender": "FR"})

    def test_route_vector_is_serialized_as_plain_json(self):
        self.assertEqual(json.loads(serialize(self.vector)),
                         {"$type": "RouteVector", "sender": "CH", "costs": {"CH": 0, "AT": 1, "FR": 16}})

    def test_data_is_serialized_as_plain_json(self):
        self.assertEqual(json.loads(serialize(self.data)),
                         {"$type": "Data", "sender": "FR", "src": "PT", "dst": "AT",
                          "payload": "perché no?", "ttl": 14, "path": ["PT", "ES", "FR"]})

    def test_payload_is_opaque(self):
        # a payload that looks like one of our messages is still just text for whoever forwards it
        data = Data(sender="PT", src="PT", dst="AT", payload=serialize(self.hello), ttl=16, path=("PT",))
        self.assertEqual(deserialize(serialize(data)).payload, serialize(self.hello))

    def test_roundtrip(self):
        for message in (self.hello, self.heartbeat, self.vector, self.data):
            with self.subTest(message=message):
                self.assertEqual(deserialize(serialize(message)), message)

    def test_unknown_type_is_rejected(self):
        with self.assertRaises(NotImplementedError):
            deserialize('{"$type": "War", "sender": "FR"}')


if __name__ == "__main__":
    unittest.main()
