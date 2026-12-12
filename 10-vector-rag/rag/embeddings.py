"""Embedding providers behind one interface.

Two implementations:

- ``TfidfEmbedder`` — pure NumPy TF-IDF (sublinear TF, smoothed IDF,
  L2-normalized rows). No downloads, no API keys. This is the verified
  fallback path: it always runs, including offline.
- ``SentenceTransformerEmbedder`` — local ``all-MiniLM-L6-v2`` via
  sentence-transformers (384-dim dense vectors, true semantic search).
  Free to run; the model (~80 MB) downloads once from Hugging Face.

Both expose ``fit(texts)``, ``embed_documents(texts)`` and
``embed_query(text)`` returning L2-normalized float32 arrays, so cosine
similarity is a dot product everywhere downstream.
"""
from __future__ import annotations

import math
import re
from collections import Counter

import numpy as np

_TOKEN = re.compile(r"[a-z0-9]+")
_STOPWORDS = set(
    "a an the and or of to in is are was were be been being for on with as by at from "
    "that this it its into than then so such can will would should may not no do does "
    "have has had you your we our they their what when how why which who whom".split()
)


def tokenize(text: str) -> list[str]:
    return [t for t in _TOKEN.findall(text.lower()) if t not in _STOPWORDS and len(t) > 1]


class TfidfEmbedder:
    name = "tfidf"

    def __init__(self) -> None:
        self.vocab: dict[str, int] = {}
        self.idf: np.ndarray | None = None

    def fit(self, texts: list[str]) -> "TfidfEmbedder":
        df: Counter[str] = Counter()
        for text in texts:
            df.update(set(tokenize(text)))
        # Keep terms that appear in at least one doc; sort for determinism.
        terms = sorted(df)
        self.vocab = {t: i for i, t in enumerate(terms)}
        n = max(len(texts), 1)
        self.idf = np.array(
            [math.log((1 + n) / (1 + df[t])) + 1.0 for t in terms], dtype=np.float32
        )
        return self

    def _vectorize(self, text: str) -> np.ndarray:
        assert self.idf is not None, "call fit() first"
        vec = np.zeros(len(self.vocab), dtype=np.float32)
        for term, count in Counter(tokenize(text)).items():
            idx = self.vocab.get(term)
            if idx is not None:
                vec[idx] = (1.0 + math.log(count)) * self.idf[idx]
        norm = np.linalg.norm(vec)
        return vec / norm if norm > 0 else vec

    def embed_documents(self, texts: list[str]) -> np.ndarray:
        return np.vstack([self._vectorize(t) for t in texts]).astype(np.float32)

    def embed_query(self, text: str) -> np.ndarray:
        return self._vectorize(text)

    @property
    def dimension(self) -> int:
        return len(self.vocab)

    def state_dict(self) -> dict:
        return {"vocab": self.vocab, "idf": self.idf.tolist() if self.idf is not None else []}

    @classmethod
    def from_state(cls, state: dict) -> "TfidfEmbedder":
        obj = cls()
        obj.vocab = {k: int(v) for k, v in state["vocab"].items()}
        obj.idf = np.array(state["idf"], dtype=np.float32)
        return obj


class SentenceTransformerEmbedder:
    name = "sentence-transformers/all-MiniLM-L6-v2"

    def __init__(self, model_name: str = "all-MiniLM-L6-v2") -> None:
        from sentence_transformers import SentenceTransformer  # lazy import

        self.model_name = model_name
        self._model = SentenceTransformer(model_name)

    def fit(self, texts: list[str]) -> "SentenceTransformerEmbedder":
        return self  # pretrained model; nothing to fit

    def embed_documents(self, texts: list[str]) -> np.ndarray:
        vecs = self._model.encode(texts, normalize_embeddings=True, show_progress_bar=False)
        return np.asarray(vecs, dtype=np.float32)

    def embed_query(self, text: str) -> np.ndarray:
        return self.embed_documents([text])[0]

    @property
    def dimension(self) -> int:
        return int(self._model.get_sentence_embedding_dimension())

    def state_dict(self) -> dict:
        return {"model_name": self.model_name}

    @classmethod
    def from_state(cls, state: dict) -> "SentenceTransformerEmbedder":
        return cls(state.get("model_name", "all-MiniLM-L6-v2"))


def get_embedder(kind: str):
    if kind == "tfidf":
        return TfidfEmbedder()
    if kind in ("st", "sentence-transformers"):
        return SentenceTransformerEmbedder()
    raise ValueError(f"unknown embedder: {kind!r} (expected 'tfidf' or 'st')")


def load_embedder(kind: str, state: dict):
    if kind == "tfidf":
        return TfidfEmbedder.from_state(state)
    return SentenceTransformerEmbedder.from_state(state)
