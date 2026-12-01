"""Shared lexical-search defaults and text normalization."""

import re
from pathlib import Path

BM25_K1 = 1.5
BM25_B = 0.75
DEFAULT_SEARCH_LIMIT = 10
STOPWORDS_PATH = Path(__file__).resolve().parents[1] / "data" / "stopwords.txt"
STOPWORDS = frozenset(STOPWORDS_PATH.read_text(encoding="utf-8").casefold().split())
TOKEN_PATTERN = re.compile(r"[^\W_]+(?:['’][^\W_]+)*", re.UNICODE)


def tokenize(text: str) -> list[str]:
    return [term for term in TOKEN_PATTERN.findall(text.casefold()) if term not in STOPWORDS]
