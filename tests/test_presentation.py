import json
import unittest

from diplomacy.messages import Hello
from diplomacy.remote.presentation import deserialize, serialize


class TestPresentation(unittest.TestCase):
    hello = Hello(sender="FR", name="France")

    def test_hello_is_serialized_as_plain_json(self):
        self.assertEqual(json.loads(serialize(self.hello)),
                         {"$type": "Hello", "sender": "FR", "name": "France"})

    def test_roundtrip(self):
        self.assertEqual(deserialize(serialize(self.hello)), self.hello)

    def test_unknown_type_is_rejected(self):
        with self.assertRaises(NotImplementedError):
            deserialize('{"$type": "War", "sender": "FR"}')


if __name__ == "__main__":
    unittest.main()
