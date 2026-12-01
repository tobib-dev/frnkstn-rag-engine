"""Consume AMQP-encoded JSON documents over RabbitMQ's native Stream protocol."""

import asyncio
import json
import logging
import os
import signal

from rstream import (
    Consumer,
    ConsumerOffsetSpecification,
    OffsetType,
    amqp_decoder,
)

from lib.inverted_index import InvertedIndex

logger = logging.getLogger(__name__)


async def consume(index: InvertedIndex) -> None:
    stream = os.environ.get("RABBITMQ_STREAM_NAME", "frnkstn-messages")
    failure: Exception | None = None

    async def on_connection_closed(_info) -> None:
        nonlocal failure
        failure = ConnectionError("RabbitMQ Stream connection closed; restart to replay")
        consumer.stop()

    async def on_message(message, context) -> None:
        nonlocal failure
        if failure is not None:
            return
        try:
            document = json.loads(message.body)
            index.add_document(document)
        except (ValueError, TypeError, UnicodeError):
            # Do not log message bodies: they may contain private conversations.
            logger.warning("Rejected invalid document at stream offset %s", context.offset)
        except Exception as exc:
            failure = exc
            consumer.stop()

    async with Consumer(
        host=os.environ.get("RABBITMQ_STREAM_HOST", "localhost"),
        port=int(os.environ.get("RABBITMQ_STREAM_PORT", "5552")),
        username=os.environ.get("RABBITMQ_USERNAME", "guest"),
        password=os.environ.get("RABBITMQ_PASSWORD", "guest"),
        vhost=os.environ.get("RABBITMQ_VHOST", "/"),
        on_close_handler=on_connection_closed,
    ) as consumer:
        await consumer.create_stream(stream, exists_ok=True)
        # shortcut: index is in memory; add durable storage before stream retention prunes history.
        await consumer.subscribe(
            stream=stream,
            callback=on_message,
            decoder=amqp_decoder,
            offset_specification=ConsumerOffsetSpecification(OffsetType.FIRST),
        )
        loop = asyncio.get_running_loop()
        for signum in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(signum, consumer.stop)
        try:
            logger.info("Consuming stream %s from its first retained message", stream)
            await consumer.run()
            if failure is not None:
                raise failure
        finally:
            for signum in (signal.SIGINT, signal.SIGTERM):
                loop.remove_signal_handler(signum)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    try:
        asyncio.run(consume(InvertedIndex()))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
