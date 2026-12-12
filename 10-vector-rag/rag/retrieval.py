"""Retrieval + extractive answer composition.

``/ask`` needs no external LLM key: it retrieves the top chunks, selects
the sentences most relevant to the question, and composes an answer
where every sentence carries a citation like ``[1]`` pointing at its
source chunk. Extractive composition cannot hallucinate text that is
not in the corpus — the answer is assembled from retrieved sentences.

Where an LLM slots in: replace ``compose_extractive_answer`` with a call
that sends the same retrieved chunks (with the same citation contract)
to a chat model, e.g.::

    prompt = f"Answer using only the sources below. Cite as [n].\\n{sources}\\nQ: {q}"

The retrieval, filtering, and evaluation layers do not change.
"""
from __future__ import annotations

import re
from pathlib import Path

from .embeddings import load_embedder, tokenize
from .store import NumpyVectorStore, SearchHit

_SENTENCE = re.compile(r"(?<=[.!?])\s+")


class Retriever:
    def __init__(self, index_dir: Path) -> None:
        self.store, kind, state = NumpyVectorStore.load(index_dir)
        self.embedder = load_embedder(kind, state)
        self.embedder_kind = kind

    def search(
        self, query: str, k: int = 5, topic: str | None = None, doc_id: str | None = None
    ) -> list[SearchHit]:
        return self.store.search(self.embedder.embed_query(query), k=k, topic=topic, doc_id=doc_id)

    def ask(self, question: str, k: int = 4, topic: str | None = None) -> dict:
        hits = self.search(question, k=k, topic=topic)
        answer, citations = compose_extractive_answer(question, hits)
        return {
            "question": question,
            "answer": answer,
            "citations": citations,
            "retrieved": [h.to_dict() for h in hits],
        }


def compose_extractive_answer(question: str, hits: list[SearchHit], max_sentences: int = 4) -> tuple[str, list[dict]]:
    q_terms = set(tokenize(question))
    scored: list[tuple[float, int, str]] = []
    for rank, hit in enumerate(hits):
        body = hit.chunk.text
        prefix = f"{hit.chunk.section}. "
        if body.startswith(prefix):
            body = body[len(prefix) :]
        for sentence in _SENTENCE.split(body):
            sentence = sentence.strip()
            if len(sentence) < 25:
                continue
            overlap = len(q_terms & set(tokenize(sentence)))
            # Prefer high-overlap sentences from higher-ranked chunks.
            score = overlap + (len(hits) - rank) * 0.25
            scored.append((score, rank, sentence))
    scored.sort(key=lambda s: -s[0])
    chosen = scored[:max_sentences]
    # Present in retrieval-rank order for readability.
    chosen.sort(key=lambda s: s[1])

    parts: list[str] = []
    citations: list[dict] = []
    seen: dict[int, int] = {}
    for _, rank, sentence in chosen:
        if rank not in seen:
            seen[rank] = len(citations) + 1
            h = hits[rank]
            citations.append(
                {
                    "n": seen[rank],
                    "chunk_id": h.chunk.chunk_id,
                    "doc_id": h.chunk.doc_id,
                    "title": h.chunk.title,
                    "section": h.chunk.section,
                    "score": round(h.score, 4),
                }
            )
        parts.append(f"{sentence} [{seen[rank]}]")
    answer = " ".join(parts) if parts else "No relevant passages found in the corpus."
    return answer, citations
