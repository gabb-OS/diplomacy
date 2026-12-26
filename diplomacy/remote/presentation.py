"""Presentation layer: messages <-> JSON strings (same design as dpongpy)."""

import json
from diplomacy.messages import Data, Heartbeat, Hello, RouteVector

# true = output easier to read via newlines and spaces (but increased messages size)
_DEBUG = True


class Serializer:
    primitives = [int, float, str, bool, type(None)]
    containers = [list, tuple, set]

    def serialize(self, obj) -> str:
        return json.dumps(self._serialize(obj), indent=2 if _DEBUG else None)

    def _serialize(self, obj):
        if any(isinstance(obj, primitive) for primitive in self.primitives):
            return obj
        elif isinstance(obj, dict):
            return {key: self._serialize(value) for key, value in obj.items()}
        elif any(isinstance(obj, container) for container in self.containers):
            return [self._serialize(item) for item in obj]
        else:
            return self._serialize_any(obj)

    def _serialize_any(self, obj):
        # selects the appropriate method via reflection, e.g. Hello -> _serialize_hello
        for klass in type(obj).mro():
            method_name = f"_serialize_{klass.__name__.lower()}"
            if hasattr(self, method_name):
                return getattr(self, method_name)(obj)
        raise NotImplementedError(f"Serialization for {type(obj).__name__} is not implemented")

    def _to_dict(self, obj, *attributes):
        data = {name: self._serialize(getattr(obj, name)) for name in attributes}
        data["$type"] = type(obj).__name__
        return data

    def _serialize_hello(self, message: Hello):
        return self._to_dict(message, "sender", "name")

    def _serialize_heartbeat(self, message: Heartbeat):
        return self._to_dict(message, "sender")

    def _serialize_routevector(self, message: RouteVector):
        return self._to_dict(message, "sender", "costs")

    def _serialize_data(self, message: Data):
        return self._to_dict(message, "sender", "src", "dst", "payload", "ttl", "path")


class Deserializer:
    def deserialize(self, input: str):
        return self._deserialize(json.loads(input))

    def _deserialize(self, obj):
        if isinstance(obj, dict):
            if "$type" in obj:
                return self._deserialize_any(obj)
            return {key: self._deserialize(value) for key, value in obj.items()}
        if isinstance(obj, list):
            return [self._deserialize(item) for item in obj]
        return obj

    def _deserialize_any(self, obj):
        type_name = obj["$type"]
        method_name = f"_deserialize_{type_name.lower()}"
        if hasattr(self, method_name):
            return getattr(self, method_name)(obj)
        raise NotImplementedError(f"Deserialization for {type_name} is not implemented")

    def _from_dict(self, obj: dict, *attributes):
        return [self._deserialize(obj[name]) for name in attributes]

    def _deserialize_hello(self, obj):
        return Hello(*self._from_dict(obj, "sender", "name"))

    def _deserialize_heartbeat(self, obj):
        return Heartbeat(*self._from_dict(obj, "sender"))

    def _deserialize_routevector(self, obj):
        return RouteVector(*self._from_dict(obj, "sender", "costs"))

    def _deserialize_data(self, obj):
        *fields, path = self._from_dict(obj, "sender", "src", "dst", "payload", "ttl", "path")
        return Data(*fields, path=tuple(path))  # the path arrives as a list


DEFAULT_SERIALIZER = Serializer()
DEFAULT_DESERIALIZER = Deserializer()


def serialize(obj, serializer=DEFAULT_SERIALIZER) -> str:
    return serializer.serialize(obj)


def deserialize(input: str, deserializer=DEFAULT_DESERIALIZER):
    return deserializer.deserialize(input)
