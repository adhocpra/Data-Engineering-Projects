"""Ingestion pipeline: corpus markdown -> chunks -> embeddings -> index.

Usage:
    python -m rag.ingest --embedder tfidf          # verified offline path
    python -m rag.ingest --embedder st             # sentence-transformers
    DATABASE_URL=postgresql://... python -m rag.ingest --store pgvector
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path

from .chunking import load_corpus
from .embeddings import get_embedder
from .store import NumpyVectorStore, PgVectorStore

ROOT = Path(__file__).resolve().parent.parent


def run(corpus_dir: Path, index_dir: Path, embedder_kind: str, store_kind: str) -> dict:
    chunks = load_corpus(corpus_dir)
    if not chunks:
        raise SystemExit(f"no markdown files found in {corpus_dir}")
    embedder = get_embedder(embedder_kind).fit([c.text for c in chunks])
    vectors = embedder.embed_documents([c.text for c in chunks])

    docs = sorted({c.doc_id for c in chunks})
    stats = {
        "documents": len(docs),
        "chunks": len(chunks),
        "dimension": int(vectors.shape[1]),
        "embedder": embedder.name,
        "store": store_kind,
    }

    if store_kind == "pgvector":
        dsn = os.environ.get("DATABASE_URL")
        if not dsn:
            raise SystemExit("DATABASE_URL must be set for --store pgvector")
        PgVectorStore(dsn, dimension=int(vectors.shape[1])).upsert(chunks, vectors)
    else:
        NumpyVectorStore(chunks, vectors).save(index_dir, embedder_kind, embedder.state_dict())
    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--corpus", type=Path, default=ROOT / "corpus")
    parser.add_argument("--index-dir", type=Path, default=ROOT / "index")
    parser.add_argument("--embedder", choices=["tfidf", "st"], default="tfidf")
    parser.add_argument("--store", choices=["numpy", "pgvector"], default="numpy")
    args = parser.parse_args()
    stats = run(args.corpus, args.index_dir, args.embedder, args.store)
    print("Ingestion complete:")
    for k, v in stats.items():
        print(f"  {k}: {v}")


if __name__ == "__main__":
    main()
