"""CLI demo.

    python -m rag.cli search "how does Delta Lake time travel work"
    python -m rag.cli search "validation gates" --topic quality
    python -m rag.cli ask "Why should pipelines be idempotent?"
    python -m rag.cli stats
"""
from __future__ import annotations

import argparse
from pathlib import Path

from .retrieval import Retriever

ROOT = Path(__file__).resolve().parent.parent


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--index-dir", type=Path, default=ROOT / "index")
    sub = parser.add_subparsers(dest="command", required=True)

    p_search = sub.add_parser("search")
    p_search.add_argument("query")
    p_search.add_argument("-k", type=int, default=5)
    p_search.add_argument("--topic", default=None)

    p_ask = sub.add_parser("ask")
    p_ask.add_argument("question")
    p_ask.add_argument("-k", type=int, default=4)
    p_ask.add_argument("--topic", default=None)

    sub.add_parser("stats")
    args = parser.parse_args()
    r = Retriever(args.index_dir)

    if args.command == "stats":
        print(f"embedder: {r.embedder_kind}")
        print(f"documents: {len({c.doc_id for c in r.store.chunks})}")
        print(f"chunks: {len(r.store.chunks)}")
        topics = sorted({c.topic for c in r.store.chunks})
        print(f"topics: {', '.join(topics)}")
    elif args.command == "search":
        for i, hit in enumerate(r.search(args.query, k=args.k, topic=args.topic), 1):
            c = hit.chunk
            print(f"{i}. [{hit.score:.3f}] {c.title} — {c.section} ({c.chunk_id})")
            print(f"   {c.text[:200]}...")
    elif args.command == "ask":
        result = r.ask(args.question, k=args.k, topic=args.topic)
        print(result["answer"])
        print("\nSources:")
        for cit in result["citations"]:
            print(f"  [{cit['n']}] {cit['title']} — {cit['section']} ({cit['chunk_id']}, score {cit['score']})")


if __name__ == "__main__":
    main()
