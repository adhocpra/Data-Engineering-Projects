"""Retrieval evaluation: recall@k and MRR over a labeled question set.

Each eval item names the document that should be retrieved. A question
counts as a hit at k when the expected document appears among the top-k
*chunks* (deduplicated by document, first occurrence wins the rank).

    python -m eval.run_eval            # uses ./index
    python eval/run_eval.py --k 10
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from rag.retrieval import Retriever  # noqa: E402


def evaluate(retriever: Retriever, items: list[dict], max_k: int = 10) -> dict:
    ks = [1, 3, 5]
    hits_at = {k: 0 for k in ks}
    reciprocal_ranks: list[float] = []
    rows = []
    for item in items:
        hits = retriever.search(item["question"], k=max_k)
        ranked_docs: list[str] = []
        for h in hits:
            if h.chunk.doc_id not in ranked_docs:
                ranked_docs.append(h.chunk.doc_id)
        rank = ranked_docs.index(item["expected_doc"]) + 1 if item["expected_doc"] in ranked_docs else None
        for k in ks:
            if rank is not None and rank <= k:
                hits_at[k] += 1
        reciprocal_ranks.append(1.0 / rank if rank else 0.0)
        rows.append(
            {
                "question": item["question"],
                "expected": item["expected_doc"],
                "rank": rank,
                "top1": ranked_docs[0] if ranked_docs else None,
            }
        )
    n = len(items)
    return {
        "n_questions": n,
        "recall_at_1": round(hits_at[1] / n, 4),
        "recall_at_3": round(hits_at[3] / n, 4),
        "recall_at_5": round(hits_at[5] / n, 4),
        "mrr": round(sum(reciprocal_ranks) / n, 4),
        "rows": rows,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--index-dir", type=Path, default=ROOT / "index")
    parser.add_argument("--eval-set", type=Path, default=ROOT / "eval" / "eval_set.json")
    parser.add_argument("--k", type=int, default=10)
    parser.add_argument("--json-out", type=Path, default=None)
    args = parser.parse_args()

    retriever = Retriever(args.index_dir)
    items = json.loads(args.eval_set.read_text())
    result = evaluate(retriever, items, max_k=args.k)

    print(f"Embedder: {retriever.embedder_kind} | Questions: {result['n_questions']}")
    print(f"{'Metric':<12} {'Score':>6}")
    print("-" * 20)
    for label, key in [("Recall@1", "recall_at_1"), ("Recall@3", "recall_at_3"),
                       ("Recall@5", "recall_at_5"), ("MRR", "mrr")]:
        print(f"{label:<12} {result[key]:>6.3f}")
    misses = [r for r in result["rows"] if r["rank"] is None or r["rank"] > 1]
    if misses:
        print("\nQuestions not ranked #1:")
        for r in misses:
            print(f"  rank={r['rank']} expected={r['expected']} top1={r['top1']}")
            print(f"    Q: {r['question']}")
    if args.json_out:
        args.json_out.write_text(json.dumps(result, indent=2))
        print(f"\nWrote {args.json_out}")


if __name__ == "__main__":
    main()
