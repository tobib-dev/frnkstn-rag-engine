import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from rstream import AMQPMessage, OffsetType, amqp_decoder

from lib.inverted_index import InvertedIndex
from messaging.consumer import consume


class ConsumerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.index = InvertedIndex()
        self.consumer = AsyncMock()
        self.consumer.__aenter__.return_value = self.consumer
        self.consumer.stop = Mock()
        self.context = SimpleNamespace(offset=42)

    async def run_consumer(self, bodies, disconnect=False):
        async def deliver():
            callback = self.consumer.subscribe.call_args.kwargs["callback"]
            for body in bodies:
                # Exercise the same AMQP envelope used by the Go publisher.
                message = amqp_decoder(bytes(AMQPMessage(body=body)))
                await callback(message, self.context)
            if disconnect:
                await factory.call_args.kwargs["on_close_handler"](None)

        self.consumer.run.side_effect = deliver
        loop = asyncio.get_running_loop()
        with (
            patch("messaging.consumer.Consumer", return_value=self.consumer) as factory,
            patch.dict("os.environ", {"RABBITMQ_STREAM_NAME": "test-messages"}, clear=True),
            patch.object(loop, "add_signal_handler"),
            patch.object(loop, "remove_signal_handler"),
        ):
            await consume(self.index)

    async def test_ingestion_replay_and_configuration(self):
        body = json.dumps({"id": "1", "content": "search me", "author_id": "author"}).encode()
        await self.run_consumer([body, body])
        self.assertEqual(len(self.index.documents), 1)
        self.assertEqual(self.index.search("search")[0]["author_id"], "author")
        self.consumer.create_stream.assert_awaited_once_with("test-messages", exists_ok=True)
        subscription = self.consumer.subscribe.call_args.kwargs
        self.assertEqual(subscription["stream"], "test-messages")
        self.assertEqual(subscription["offset_specification"].offset_type, OffsetType.FIRST)
        self.consumer.__aexit__.assert_awaited_once()

    async def test_invalid_messages_do_not_block_valid_documents(self):
        with self.assertLogs("messaging.consumer", level="WARNING") as logs:
            await self.run_consumer([
                b"not JSON", b"[]", b"\xff", b'{"id":"1","content":false}',
                b'{"id":"2","content":"valid"}',
            ])
        self.assertEqual(len(logs.output), 4)
        self.assertTrue(all("42" in line for line in logs.output))
        self.assertEqual(self.index.search("valid")[0]["id"], "2")

    async def test_unexpected_failure_stops_consumer_and_closes_connection(self):
        with patch.object(self.index, "add_document", side_effect=RuntimeError("index failed")):
            with self.assertRaisesRegex(RuntimeError, "index failed"):
                await self.run_consumer([b'{"id":"1","content":"valid"}'])
        self.consumer.stop.assert_called_once()
        self.consumer.__aexit__.assert_awaited_once()

    async def test_connection_loss_exits_with_error(self):
        with self.assertRaisesRegex(ConnectionError, "restart to replay"):
            await self.run_consumer([], disconnect=True)
        self.consumer.stop.assert_called_once()
        self.consumer.__aexit__.assert_awaited_once()


if __name__ == "__main__":
    unittest.main()
