# Vector Search & RAG over a Data-Engineering Knowledge Base

**Author:** Pravat Adhikari — [github.com/adhocpra](https://github.com/adhocpra)

A retrieval-augmented generation (RAG) system built the way a data engineer builds pipelines: a documented ingestion contract, deterministic chunking with metadata, a swappable embedding layer, a vector store behind a clean interface, an evaluation harness with a labeled question set, and an API that returns cited answers. It runs locally with **no paid APIs and no API keys**.

The corpus is 15 practitioner notes on data engineering (medallion architecture, Delta Lake, Spark, Airflow, dbt, data quality, modeling, streaming, governance, and more). Ask it *"Why quarantine failed records instead of dropping them?"* and it retrieves the right passage and answers with citations back to the source chunk.

## Architecture

```mermaid
flowchart LR
    subgraph Ingestion
        A[corpus/*.md<br/>15 markdown docs] --> B[Heading-aware chunking<br/>900 chars, 150 overlap<br/>+ metadata]
        B --> C[Embeddings<br/>TF-IDF fallback<br/>or all-MiniLM-L6-v2]
        C --> D[(Vector store<br/>NumPy exact search<br/>or pgvector + HNSW)]
    end
    subgraph Serving
        E[FastAPI] -->|/search| F[Semantic search<br/>+ metadata filters]
        E -->|/ask| G[Retrieval + extractive<br/>answer with citations]
        H[CLI demo] --> F
        H --> G
    end
    D --> F
    D --> G
    I[Eval harness<br/>23 labeled questions<br/>Recall@k, MRR] --> D
```

## Design decisions

- **Chunking** — split on markdown headings first (a chunk never spans two sections), then pack paragraphs into ≤900-character chunks with 150-character overlap. Every chunk carries `doc_id`, `title`, `topic`, `section`, and `chunk_index` metadata, which powers filtered search and precise citations.
- **Embeddings** — two providers behind one interface. The default verified path is a pure-NumPy TF-IDF embedder (sublinear TF, smoothed IDF, L2-normalized) that runs anywhere, offline. `--embedder st` switches to the local `all-MiniLM-L6-v2` sentence-transformer (384-dim dense vectors, true semantic matching) — free, one-time ~80 MB download.
- **Vector store** — two backends behind one interface. `NumpyVectorStore` does exact cosine search and persists to `index.npz` + `chunks.json` (the verified local path). `PgVectorStore` targets Postgres + pgvector with an HNSW index (`docker-compose.yml` included) — the production-shaped path, with metadata filters pushed into SQL before ranking.
- **Answers without an LLM key** — `/ask` composes an *extractive* answer: it selects the retrieved sentences most relevant to the question and cites each one (`[1]`, `[2]`, …). Extractive composition cannot invent text that is not in the corpus. The code documents exactly where a chat model slots in (same retrieved chunks, same citation contract).
- **Evaluation before opinions** — a 23-question labeled eval set measures Recall@1/3/5 and MRR. Retrieval is tuned against numbers, not vibes: if the right chunk is not retrieved, no generator can save the answer.

## Verified results

Run on the TF-IDF path (Python 3.12, NumPy exact search):

```
Ingestion complete:
  documents: 15
  chunks: 45
  dimension: 913
  embedder: tfidf
  store: numpy
```

```
Embedder: tfidf | Questions: 23
Metric        Score
--------------------
Recall@1      0.957
Recall@3      1.000
Recall@5      1.000
MRR           0.978
```

22 of 23 questions retrieve the expected document at rank 1; the remaining question ranks it 2nd. Full per-question results: [`eval/results-tfidf.json`](eval/results-tfidf.json).

Example `/ask` output:

> An idempotent pipeline produces the same result whether it runs once or five times for the same input. [1] Most production pipelines choose at-least-once plus idempotent sinks because it is simpler to reason about and cheaper to operate. [2] Write partitioned output deliberately, compact small files, and make jobs idempotent so a rerun after failure produces the same result instead of duplicates. [3] Make every task idempotent so retries and backfills are safe. [4]

## How to run

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python -m rag.ingest --embedder tfidf        # build the index
python eval/run_eval.py                      # Recall@k / MRR table
python -m rag.cli ask "Why should pipelines be idempotent?"
uvicorn rag.app:app --port 8000              # API at localhost:8000
```

Semantic embeddings and pgvector:

```bash
pip install sentence-transformers            # then:
python -m rag.ingest --embedder st

docker compose up -d                         # Postgres + pgvector
pip install "psycopg[binary]"
DATABASE_URL=postgresql://rag:rag@localhost:5432/rag \
  python -m rag.ingest --store pgvector --embedder st
```

API examples:

```bash
curl "localhost:8000/search?q=quarantine+failed+records&topic=quality"
curl -X POST localhost:8000/ask -H 'Content-Type: application/json' \
  -d '{"question": "How does Delta Lake time travel work?"}'
```

## Project layout

```
corpus/                  15 markdown knowledge docs (front-matter: title, topic)
rag/
  chunking.py            heading-aware chunking + metadata
  embeddings.py          TF-IDF embedder + sentence-transformers embedder
  store.py               NumPy exact store + pgvector/HNSW store
  ingest.py              ingestion pipeline CLI
  retrieval.py           retriever + extractive cited answers
  app.py                 FastAPI: /health /search /ask
  cli.py                 CLI demo: search / ask / stats
eval/
  eval_set.json          23 labeled questions with expected documents
  run_eval.py            Recall@1/3/5 + MRR harness
  results-tfidf.json     verified run output
tests/test_pipeline.py   smoke tests (chunking, search, filters, citations)
docker-compose.yml       Postgres 16 + pgvector
RUNBOOK.md               step-by-step run/extend/port guide
INTERVIEW-PREP.md        RAG/vector interview Q&A grounded in this project
RESUME-EVIDENCE.md       truthful resume bullets and experience bands
```

## How this maps to Databricks

This project mirrors the Databricks Vector Search architecture I work adjacent to in production data engineering:

| This project | Databricks equivalent |
|---|---|
| `corpus/*.md` + chunking job | Delta table of source documents; chunking in a Spark/DLT pipeline |
| Embeddings layer | Databricks embedding model endpoints (e.g. `databricks-bge-large-en`) or a managed embedding column |
| pgvector / NumPy index | **Databricks Vector Search** index (Delta Sync index keeps vectors in step with the source Delta table) |
| Metadata (`topic`, `doc_id`) | Unity Catalog–governed columns; filters in the Vector Search query API |
| `/ask` extractive answer | RAG chain on Model Serving / Mosaic AI Agent Framework with the same retrieve-then-cite contract |
| Eval harness (Recall@k, MRR) | MLflow evaluation of the retrieval step before generation is tuned |

The engineering habits transfer directly: governed source tables in Unity Catalog, incremental sync instead of full re-embeds, metadata filters for access control, and retrieval quality measured before generation quality is debated.

## Skills demonstrated

Vector embeddings and cosine similarity · chunking strategy design · pgvector + HNSW indexing · metadata-filtered retrieval · FastAPI service design · retrieval evaluation (Recall@k, MRR) · extractive answer composition with citations · pipeline idempotency and reproducibility · Python packaging and testing.
