import math
import unittest

from lib.inverted_index import InvertedIndex
from lib.search_utils import tokenize


class IndexTests(unittest.TestCase):
    def test_normalization(self):
        self.assertEqual(tokenize("CAFÉ, RabbitMQ_stream 123!"), ["café", "rabbitmq", "stream", "123"])

    def test_bm25_ranking_and_metadata(self):
        index = InvertedIndex()
        index.add_document({"id": "1", "content": "rabbit rabbit", "channel_id": "private"})
        index.add_document({"id": "2", "content": "rabbit stream"})
        matches = index.search("RABBIT!")
        self.assertEqual([match["id"] for match in matches], ["1", "2"])
        self.assertAlmostEqual(matches[0]["score"], math.log1p(0.5 / 2.5) * 5 / 3.5)
        self.assertEqual(matches[0]["channel_id"], "private")
        self.assertEqual(index.search("stream", limit=1)[0]["id"], "2")

    def test_replay_replace_and_remove(self):
        index = InvertedIndex()
        document = {"id": "1", "content": "old old words"}
        index.add_document(document)
        index.add_document(document)
        self.assertEqual(index.total_terms, 3)
        self.assertEqual(index.postings["old"], {"1": 2})
        document["content"] = "new"
        index.add_document(document)
        self.assertEqual(index.search("old"), [])
        self.assertEqual(index.total_terms, 1)
        self.assertEqual(index.search("new")[0]["id"], "1")
        self.assertTrue(index.remove_document("1"))
        self.assertFalse(index.remove_document("1"))
        self.assertEqual(index.postings, {})
        self.assertEqual(index.total_terms, 0)

    def test_invalid_update_preserves_existing_document(self):
        index = InvertedIndex()
        index.add_document({"id": "1", "content": "valid"})
        for document in (None, [], {}, {"id": "", "content": "x"},
                         {"id": True, "content": "x"}, {"id": "1", "content": None}):
            with self.subTest(document=document), self.assertRaises(ValueError):
                index.add_document(document)
        self.assertEqual(index.search("valid")[0]["id"], "1")

    def test_empty_and_unmatched_queries(self):
        index = InvertedIndex()
        self.assertEqual(index.search("anything"), [])
        index.add_document({"id": "1", "content": ""})
        self.assertEqual(index.search("anything"), [])
        index.add_document({"id": "2", "content": "words"})
        for query in ("", "!!!", "missing"):
            self.assertEqual(index.search(query), [])
        self.assertEqual(index.search("words", limit=0), [])
        with self.assertRaises(ValueError):
            index.search("words", limit=-1)


if __name__ == "__main__":
    unittest.main()
