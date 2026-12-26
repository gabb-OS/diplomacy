import json
import unittest

from diplomacy.messages import Heartbeat, Hello
from diplomacy.remote.presentation import deserialize, serialize


class TestPresentation(unittest.TestCase):
    hello = Hello(sender="FR", name="France")
    heartbeat = Heartbeat(sender="FR")

    def test_hello_is_serialized_as_plain_json(self):
        self.assertEqual(json.loads(serialize(self.hello)),
                         {"$type": "Hello", "sender": "FR", "name": "France"})

    def test_heartbeat_carries_only_the_sender(self):
        self.assertEqual(json.loads(serialize(self.heartbeat)),
                         {"$type": "Heartbeat", "sender": "FR"})

    def test_roundtrip(self):
        for message in (self.hello, self.heartbeat):
            with self.subTest(message=message):
                self.assertEqual(deserialize(serialize(message)), message)

    def test_unknown_type_is_rejected(self):
        with self.assertRaises(NotImplementedError):
            deserialize('{"$type": "War", "sender": "FR"}')


if __name__ == "__main__":
    unittest.main()
