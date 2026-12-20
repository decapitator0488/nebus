"""FastStream codec for protobuf-encoded RabbitMQ messages."""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any, TypeVar

from google.protobuf.message import DecodeError, Message
from pydantic import BaseModel

if TYPE_CHECKING:
    from fast_depends.library.serializer import SerializerProto
    from faststream.message import StreamMessage

PROTOBUF_CONTENT_TYPE = "application/x-protobuf"

ModelT = TypeVar("ModelT", bound=BaseModel)


class MessageDecodeError(Exception):
    """Raised when a RabbitMQ message cannot be decoded by the codec."""


class ProtobufCodec:
    """Encodes Pydantic models to protobuf bytes and decodes incoming messages.

    Implements FastStream's ``CodecProto``. ``bytes`` payloads are passed
    through untouched on encode so infrastructure code (retry middleware, DLQ
    replay) can republish the original wire body. ``decode`` returns the
    Pydantic model produced by ``from_proto``, hiding protobuf from handlers.
    """

    def __init__(
        self,
        message_cls: type[Message],
        to_proto: Callable[[Any], Message],
        from_proto: Callable[[Any], ModelT],
    ) -> None:
        self._message_cls = message_cls
        self._to_proto = to_proto
        self._from_proto = from_proto

    async def encode(
        self,
        msg: Any,
        serializer: SerializerProto | None = None,
    ) -> tuple[bytes, str | None]:
        del serializer
        if isinstance(msg, (bytes, bytearray, memoryview)):
            return bytes(msg), None
        if not isinstance(msg, BaseModel):
            raise TypeError(
                "ProtobufCodec expects a Pydantic model or bytes, "
                f"got {type(msg).__name__}"
            )
        proto = self._to_proto(msg)
        if not isinstance(proto, Message):
            raise TypeError(
                f"to_proto must return a protobuf message, got {type(proto).__name__}"
            )
        return proto.SerializeToString(), PROTOBUF_CONTENT_TYPE

    async def decode(self, msg: StreamMessage[Any]) -> Any:
        if msg.content_type != PROTOBUF_CONTENT_TYPE:
            raise MessageDecodeError(
                f"Unsupported content-type {msg.content_type!r}; "
                f"expected {PROTOBUF_CONTENT_TYPE!r}"
            )
        body = msg.body
        if not isinstance(body, (bytes, bytearray, memoryview)):
            raise MessageDecodeError("RabbitMQ message body must be bytes")
        proto = self._message_cls()
        try:
            proto.ParseFromString(bytes(body))
        except DecodeError as exc:
            raise MessageDecodeError(f"Malformed protobuf payload: {exc}") from exc
        return self._from_proto(proto)


__all__ = [
    "PROTOBUF_CONTENT_TYPE",
    "MessageDecodeError",
    "ProtobufCodec",
]
