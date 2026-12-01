# frnkstn RAG engine

RabbitMQ Stream ingestion into an in-memory inverted index with BM25 ranking.
Python 3.11+ and `uv` are required.

```sh
uv sync
cp .env.example .env
uv run --env-file .env python -m messaging.consumer
```

Configure `.env` for a RabbitMQ broker with the `rabbitmq_stream` plugin enabled
and its native Stream port (5552) reachable. Port 5672 is the separate AMQP
listener. The broker's advertised Stream hostname must also be reachable from
this process. On a local broker, enable the plugin with:

```sh
rabbitmq-plugins enable rabbitmq_stream
```

The consumer creates the configured stream if missing, reads from its first
retained message, and waits for new messages. SIGINT/SIGTERM close connections.
Connection loss or an unexpected indexing error exits with an error; restart the
process to rebuild the index. Malformed documents are logged by offset and skipped.
No broker offsets are committed because the index must be rebuilt after a restart.

The future frnkstn publisher should send an AMQP message whose data body is UTF-8
JSON, using this initial contract:

```json
{"id": "message-uuid", "content": "Message text", "channel_id": "channel-uuid"}
```

`id` must be a nonempty string; `content` must be a string. Other fields are
retained as metadata. Repeated IDs replace existing content, so replaying a
delivery does not duplicate the document. The publisher is not integrated yet;
its stream name and payload must agree with this configuration and contract.

Use the index directly, or pass a shared index to `messaging.consumer.consume`:

```python
from lib.inverted_index import InvertedIndex

index = InvertedIndex()
index.add_document({"id": "1", "content": "RabbitMQ stream consumer"})
matches = index.search("rabbitmq")  # Documents and metadata, with a BM25 score.
index.remove_document("1")
```

BM25 defaults, result limit, Unicode tokenization, and the stopword path are in
`lib/search_utils.py`. `data/stopwords.txt` accepts whitespace-separated words;
it starts empty. Documents and queries use the same normalization.

The index lives in one process and requires the full document history to remain
in the stream for complete recovery. Add durable storage before configuring
stream retention that removes required history. Search performs no permission
filtering; an eventual app-facing retrieval service must enforce access using
the retained metadata. This setup does not include an HTTP API or LLM generation.

Run checks:

```sh
uv run python -m unittest discover -s tests -v
```
