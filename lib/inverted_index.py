"""An in-memory inverted index with BM25 ranking."""

from collections import Counter
from math import log1p

from lib.search_utils import BM25_B, BM25_K1, DEFAULT_SEARCH_LIMIT, tokenize


class InvertedIndex:
    def __init__(self) -> None:
        self.documents: dict[str, dict] = {}
        self.postings: dict[str, dict[str, int]] = {}
        self.document_lengths: dict[str, int] = {}
        self.total_terms = 0

    def add_document(self, document: dict) -> None:
        """Insert or replace a document; repeated deliveries are idempotent."""
        if not isinstance(document, dict):
            raise ValueError("document must be a JSON object")
        document_id = document.get("id")
        if not isinstance(document_id, str) or not document_id.strip():
            raise ValueError("document id must be a nonempty string")
        if not isinstance(document.get("content"), str):
            raise ValueError("document content must be a string")

        counts = Counter(tokenize(document["content"]))
        self.remove_document(document_id)
        self.documents[document_id] = document.copy()
        length = sum(counts.values())
        self.document_lengths[document_id] = length
        self.total_terms += length
        for term, frequency in counts.items():
            self.postings.setdefault(term, {})[document_id] = frequency

    def remove_document(self, document_id: str) -> bool:
        document = self.documents.pop(document_id, None)
        if document is None:
            return False
        self.total_terms -= self.document_lengths.pop(document_id)
        for term in set(tokenize(document["content"])):
            posting = self.postings[term]
            del posting[document_id]
            if not posting:
                del self.postings[term]
        return True

    def search(self, query: str, limit: int = DEFAULT_SEARCH_LIMIT) -> list[dict]:
        """Return matching documents, metadata, and scores, highest score first."""
        if not isinstance(query, str):
            raise ValueError("query must be a string")
        if type(limit) is not int or limit < 0:
            raise ValueError("limit must be a nonnegative integer")
        if not self.total_terms or limit == 0:
            return []

        count = len(self.documents)
        average_length = self.total_terms / count
        scores: dict[str, float] = {}
        for term in set(tokenize(query)):
            posting = self.postings.get(term, {})
            idf = log1p((count - len(posting) + 0.5) / (len(posting) + 0.5))
            for document_id, frequency in posting.items():
                length = self.document_lengths[document_id]
                denominator = frequency + BM25_K1 * (
                    1 - BM25_B + BM25_B * length / average_length
                )
                scores[document_id] = scores.get(document_id, 0) + (
                    idf * frequency * (BM25_K1 + 1) / denominator
                )
        ranked = sorted(scores, key=lambda document_id: (-scores[document_id], document_id))
        return [dict(self.documents[key], score=scores[key]) for key in ranked[:limit]]
