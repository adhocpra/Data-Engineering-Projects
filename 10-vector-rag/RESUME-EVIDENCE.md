# Resume Evidence — Vector Search & RAG Project

Truthful, project-scoped claims for Pravat Adhikari. Every number below traces to a verified run in this repo (`eval/results-tfidf.json`). Do not upgrade "project" to "production" anywhere.

## Project bullets (pick 2–3)

**Vector Search & RAG Knowledge Engine** — Python, FastAPI, pgvector, sentence-transformers

- Built an end-to-end retrieval-augmented generation system over a 15-document data-engineering knowledge base: heading-aware chunking with metadata (45 chunks), dual embedding providers (TF-IDF baseline + local `all-MiniLM-L6-v2`), and metadata-filtered semantic search served via FastAPI (`/search`, `/ask`) with cited answers.
- Implemented two vector-store backends behind one interface — exact cosine search (NumPy) and Postgres/pgvector with an HNSW index — with filters applied before ranking to avoid post-filter top-k shrinkage.
- Built a labeled evaluation harness (23 questions) measuring Recall@1/3/5 and MRR; verified run: Recall@1 0.957, Recall@3/5 1.000, MRR 0.978, with per-question miss analysis driving chunking/embedding decisions.
- Designed the Databricks port: chunk table in Unity Catalog, Delta Sync Vector Search index, metadata filters as access control, MLflow-tracked retrieval evaluation.

## Skills-line additions (project-evidenced)

Vector embeddings · semantic search · RAG pipelines · pgvector · HNSW indexing · retrieval evaluation (Recall@k, MRR) · FastAPI

Only add these to a tailored resume when the JD asks for them, and keep them tied to the project bullet above — never as standalone production claims.

## Honest form-answer bands

| Form question | Answer | Basis |
|---|---|---|
| Vector databases (pgvector, Pinecone, etc.) | **Under 1 year, project-based** | This project: pgvector schema + HNSW implemented; NumPy store is the verified run path |
| RAG / retrieval-augmented generation | **Under 1 year, project-based** | This project end to end; no production RAG system |
| Embeddings / semantic search | **Under 1 year, project-based** | TF-IDF + sentence-transformers providers, cosine retrieval |
| Python APIs (FastAPI) | **Under 1 year, project-based** (Python itself: 3+ years production) | FastAPI service in this project; Python/PySpark production experience is separate and real |
| Databricks Vector Search | **No direct experience — adjacent** | Production Databricks/Delta Lake experience is real; Vector Search mapping is designed and documented, not yet run in production |
| LLMs in production | **No** | `/ask` is extractive by design; LLM slot-in is documented, not claimed |

If a form forces a single years band for "vector databases / RAG" with no project qualifier, choose the lowest band (0–1 year) rather than "no experience" **only after this project is pushed and runnable from the repo** — the Dec 11, 2026 UHG "No" was correct at the time it was answered; this project is what changes the answer going forward.

## What NOT to claim

- No production RAG, no production vector database, no LLM fine-tuning or prompt-engineering-at-scale experience.
- No sentence-transformers eval numbers until the `--embedder st` run is executed and `eval/results-st.json` is committed (README numbers are the TF-IDF verified run).
- No pgvector benchmark numbers until the Docker path is run locally; the pgvector code is implemented and reviewed, the NumPy path is the measured one.
