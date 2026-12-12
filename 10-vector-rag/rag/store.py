"""Vector store layer.

- ``NumpyVectorStore`` — exact cosine-similarity search over an in-memory
  matrix, persisted to ``index.npz`` + ``chunks.json``. This is the
  verified local path (no Docker, no server). Exact search is O(n·d);
  fine for thousands of chunks and the right baseline to measure an ANN
  index against.
- ``PgVectorStore`` — the same interface on Postgres + pgvector, with an
  HNSW index. Used when ``DATABASE_URL`` is set (see docker-compose.yml).
  Requires ``psycopg[binary]``.

Both return ``SearchHit`` objects ranked by cosine similarity and support
metadata filtering (topic, doc_id) applied *before* ranking so filters
never shrink a top-k result set after the fact.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from .chunking import Chunk


@dataclass
class SearchHit:
    chunk: Chunk
    score: float

    def to_dict(self) -> dict:
        d = self.chunk.to_dict()
        d["score"] = round(float(self.score), 4)
        return d


class NumpyVectorStore:
    def __init__(self, chunks: list[Chunk], vectors: np.ndarray) -> None:
        assert len(chunks) == vectors.shape[0]
        self.chunks = chunks
        self.vectors = vectors.astype(np.float32)

    # -- persistence -----------------------------------------------------
    def save(self, index_dir: Path, embedder_kind: str, embedder_state: dict) -> None:
        index_dir.mkdir(parents=True, exist_ok=True)
        np.savez_compressed(index_dir / "index.npz", vectors=self.vectors)
        payload = {
            "embedder_kind": embedder_kind,
            "embedder_state": embedder_state,
            "dimension": int(self.vectors.shape[1]),
            "chunks": [c.to_dict() for c in self.chunks],
        }
        (index_dir / "chunks.json").write_text(json.dumps(payload, indent=2))

    @classmethod
    def load(cls, index_dir: Path) -> tuple["NumpyVectorStore", str, dict]:
        payload = json.loads((index_dir / "chunks.json").read_text())
        vectors = np.load(index_dir / "index.npz")["vectors"]
        chunks = [Chunk(**c) for c in payload["chunks"]]
        return cls(chunks, vectors), payload["embedder_kind"], payload["embedder_state"]

    # -- search ----------------------------------------------------------
    def search(
        self,
        query_vector: np.ndarray,
        k: int = 5,
        topic: str | None = None,
        doc_id: str | None = None,
    ) -> list[SearchHit]:
        scores = self.vectors @ query_vector.astype(np.float32)  # cosine (normalized)
        order = np.argsort(-scores)
        hits: list[SearchHit] = []
        for i in order:
            chunk = self.chunks[int(i)]
            if topic and chunk.topic != topic:
                continue
            if doc_id and chunk.doc_id != doc_id:
                continue
            hits.append(SearchHit(chunk=chunk, score=float(scores[int(i)])))
            if len(hits) >= k:
                break
        return hits


class PgVectorStore:
    """Postgres + pgvector backend. Cosine distance operator ``<=>``;
    HNSW index for approximate nearest neighbors at scale."""

    DDL = """
    CREATE EXTENSION IF NOT EXISTS vector;
    CREATE TABLE IF NOT EXISTS chunks (
        chunk_id    TEXT PRIMARY KEY,
        doc_id      TEXT NOT NULL,
        title       TEXT,
        topic       TEXT,
        section     TEXT,
        text        TEXT NOT NULL,
        source_path TEXT,
        chunk_index INT,
        embedding   vector({dim})
    );
    CREATE INDEX IF NOT EXISTS chunks_embedding_hnsw
        ON chunks USING hnsw (embedding vector_cosine_ops)
        WITH (m = 16, ef_construction = 64);
    CREATE INDEX IF NOT EXISTS chunks_topic_idx ON chunks (topic);
    """

    def __init__(self, dsn: str, dimension: int) -> None:
        import psycopg  # lazy: only needed for the pgvector path

        self._psycopg = psycopg
        self.dsn = dsn
        self.dimension = dimension
        with psycopg.connect(dsn) as conn:
            conn.execute(self.DDL.format(dim=dimension))
            conn.commit()

    def upsert(self, chunks: list[Chunk], vectors: np.ndarray) -> None:
        rows = [
            (
                c.chunk_id, c.doc_id, c.title, c.topic, c.section, c.text,
                c.source_path, c.chunk_index, "[" + ",".join(map(str, v.tolist())) + "]",
            )
            for c, v in zip(chunks, vectors)
        ]
        with self._psycopg.connect(self.dsn) as conn:
            with conn.cursor() as cur:
                cur.executemany(
                    """INSERT INTO chunks VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s::vector)
                       ON CONFLICT (chunk_id) DO UPDATE SET
                         text = EXCLUDED.text, embedding = EXCLUDED.embedding""",
                    rows,
                )
            conn.commit()

    def search(
        self,
        query_vector: np.ndarray,
        k: int = 5,
        topic: str | None = None,
        doc_id: str | None = None,
    ) -> list[SearchHit]:
        q = "[" + ",".join(map(str, query_vector.tolist())) + "]"
        sql = """SELECT chunk_id, doc_id, title, topic, section, text,
                        source_path, chunk_index,
                        1 - (embedding <=> %s::vector) AS score
                 FROM chunks WHERE TRUE"""
        params: list = [q]
        if topic:
            sql += " AND topic = %s"
            params.append(topic)
        if doc_id:
            sql += " AND doc_id = %s"
            params.append(doc_id)
        sql += " ORDER BY embedding <=> %s::vector LIMIT %s"
        params += [q, k]
        hits = []
        with self._psycopg.connect(self.dsn) as conn:
            for row in conn.execute(sql, params):
                chunk = Chunk(
                    chunk_id=row[0], doc_id=row[1], title=row[2], topic=row[3],
                    section=row[4], text=row[5], source_path=row[6], chunk_index=row[7],
                )
                hits.append(SearchHit(chunk=chunk, score=float(row[8])))
        return hits
