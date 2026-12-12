# Interview Prep — Vector Databases & RAG

For Pravat Adhikari. Every answer is grounded in the project in this repo plus production data-engineering experience (Databricks/PySpark pipelines, data quality gates, orchestration). **Honesty rule used throughout:** this is project-based RAG experience, not production RAG — say so plainly if asked, then show the depth of the project. Interviewers respect the distinction; the project carries the technical weight.

**Opening framing (30 seconds):** "My production background is data engineering — Databricks, PySpark, Delta Lake, pipeline quality gates. RAG is where that discipline meets AI: the retrieval layer is a data pipeline. I built one end to end — heading-aware chunking with metadata, two embedding providers, pgvector with an HNSW index, metadata-filtered search behind FastAPI, and a labeled eval harness measuring Recall@k and MRR. On Databricks the same design maps to Delta Sync Vector Search indexes governed by Unity Catalog."

---

## 1. Walk me through how your RAG system works.

Documents are chunked, embedded, and indexed offline. At query time the question is embedded with the same model, nearest-neighbor search returns the top-k chunks, and those chunks ground the answer. In my project: 15 markdown docs → 45 chunks via heading-aware chunking (≤900 chars, 150 overlap, metadata on every chunk) → embeddings → vector store → FastAPI `/search` and `/ask`. `/ask` composes a cited answer from retrieved sentences; the same chunks and citation contract feed an LLM in the production version. The eval harness (23 labeled questions) measures Recall@1 0.957, Recall@3/5 1.000, MRR 0.978 on the TF-IDF path.

## 2. How do you choose a chunking strategy?

Chunking is the highest-leverage decision because retrieval can only return what chunking made findable. I split on document structure first — markdown headings — because section boundaries are semantic boundaries; a chunk spanning two topics matches neither well. Then I pack paragraphs to a size cap (~900 chars here) with overlap (~150) so facts straddling a boundary stay retrievable. Trade-offs: larger chunks carry more context for the generator but dilute the embedding and waste context window; smaller chunks rank more precisely but can lose the sentence that makes a fact interpretable. I validate with the eval set rather than intuition — change chunk size, re-run Recall@k. For code or tables I'd chunk differently (AST-aware, row-group-aware); for prose, structure-aware beats fixed-size.

## 3. How do you pick an embedding model?

By evaluation on my own questions, not leaderboard alone. Criteria: retrieval quality on domain text, dimension (storage/latency cost), context length, language coverage, and where it runs (local vs API — data governance often decides). In the project I implemented two providers behind one interface: a TF-IDF baseline that runs anywhere, and `all-MiniLM-L6-v2` (384-dim) for true semantic matching. TF-IDF needs shared vocabulary; dense models match paraphrases ("rerun safely" → "idempotent"). In production on Databricks I'd evaluate `databricks-bge-large-en` against the same labeled set and log both to MLflow. Key rule: query and document embeddings must come from the same model and version — mixing models silently destroys ranking.

## 4. HNSW vs IVF — how do ANN indexes work, and which do you use?

Exact search is O(n·d) per query — fine for my 45 chunks and the right baseline, but it doesn't scale to millions. ANN indexes trade a little recall for large speedups. **HNSW** builds a multi-layer proximity graph; queries greedily descend from coarse to fine layers. High recall, fast queries, but memory-hungry and slower to build; parameters `m` (graph degree) and `ef_construction`/`ef_search` tune the recall/latency trade. **IVF** clusters vectors into Voronoi cells; queries search only the nearest cells (`nprobe`). Cheaper memory, faster builds, but recall depends on cluster balance and `nprobe`. My pgvector schema uses HNSW (`m=16, ef_construction=64`, cosine ops) because the corpus is read-heavy and recall matters more than build time. At very large scale with frequent rebuilds, IVF (or IVF-PQ with product quantization to compress vectors) earns its place. Either way I measure recall against exact search on the eval set — ANN settings are tuned, not guessed.

## 5. What is hybrid search, and when do you need it?

Hybrid search combines dense vector retrieval (semantic) with sparse keyword retrieval (BM25/TF-IDF, exact terms), typically fused with Reciprocal Rank Fusion. Dense models miss exact identifiers — error codes, drug names, SKUs, function names — where the user typed the precise token. Sparse search misses paraphrases. Production RAG usually runs both and fuses ranks, sometimes with a reranker on top. My project actually demonstrates both halves: the TF-IDF path *is* the sparse retriever, and the sentence-transformer path is the dense one; fusing them is the natural next step and I'd validate it on the eval set (the one rank-2 miss is a vocabulary-overlap case hybrid search handles well).

## 6. What is reranking and where does it fit?

First-stage retrieval optimizes recall cheaply (ANN over millions → top 50–100). A reranker — usually a cross-encoder that scores query and chunk *together* — reorders those candidates for precision, keeping top 3–5 for the generator. Cross-encoders are too slow to run over the whole corpus but very accurate over a shortlist. The pipeline is: retrieve wide → rerank → generate narrow. I'd add reranking when Recall@5 is high but Recall@1 lags — the right chunk is retrieved but not ranked first — which is exactly the failure mode my eval harness is built to expose.

## 7. How do you evaluate a RAG system?

Two layers, retrieval first. **Retrieval metrics** on a labeled set (question → expected source): Recall@k (is the right chunk in the top k?), MRR (how high does it rank?), and nDCG if graded relevance matters. My harness: 23 questions, Recall@1/3/5 + MRR, per-question rank reporting so misses are debuggable. **Generation metrics** come after retrieval is solid: faithfulness (is every claim supported by retrieved context?), answer relevance, and citation accuracy — measured with human review and/or LLM-as-judge, spot-checked by hand. The discipline mirrors pipeline testing: you don't tune the report layer while the silver layer is dropping rows. Every chunking/embedding/index change re-runs the same harness and the numbers are committed with the change.

## 8. How do you control hallucinations?

Grounding plus verification. (1) Retrieve before generating and instruct the model to answer only from sources, with citations — my `/ask` goes further and composes extractively, so unsupported text is impossible by construction. (2) Return "not in the corpus" when retrieval confidence is low instead of letting the model improvise; a similarity threshold gates generation. (3) Cite every claim to a chunk ID so users and auditors can verify. (4) Evaluate faithfulness explicitly. (5) Keep the corpus governed and fresh — stale chunks produce confident, wrong answers, which is a data-quality problem: the same freshness and lineage controls I apply to pipelines (source timestamps, versioned indexes, quarantine for bad documents) apply to the RAG corpus.

## 9. pgvector vs a dedicated vector database (Pinecone, Weaviate, Databricks Vector Search)?

pgvector wins when vectors live next to relational data you already govern: one system, SQL joins between vectors and business tables, transactions, familiar backups and access control. HNSW in pgvector handles millions of vectors comfortably. Dedicated vector DBs win at very large scale, high-QPS serving, or when you need specialized features (advanced filtering at scale, multi-tenancy, managed scaling). Databricks Vector Search is the natural choice in a lakehouse: Delta Sync indexes keep vectors incrementally in step with source Delta tables, Unity Catalog governs access, and the data never leaves the platform — which matters in healthcare/finance. My project implements the pgvector path with the store behind an interface, so swapping backends is a contained change — the same portability argument I'd make in an architecture review.

## 10. How does metadata filtering work, and why does it matter?

Every chunk carries structured metadata (here: `doc_id`, `topic`, `section`; in production: tenant, document date, access group, source system). Filters restrict the candidate set *before* ranking — in SQL that's a `WHERE` clause beside the distance operator; in my NumPy store the filter is applied during the scan so top-k is never shrunk after the fact (post-filtering is a classic bug: filter after taking top-5 and you may return 1 result). Metadata filtering is also the access-control story: row-level security by tenant or department, freshness cutoffs ("only docs updated this quarter"), and scoped search ("only the quality runbooks") all ride on it. In Unity Catalog terms, these are governed columns on the chunk table.

## 11. How would you scale this to millions of documents?

The pipeline scales like any data pipeline. Ingestion becomes a distributed job (Spark) chunking and embedding in parallel, writing a chunk table; embedding is the bottleneck, so batch it and cache by content hash so unchanged chunks are never re-embedded. The index moves to HNSW/IVF ANN (or a managed service) with sharding by tenant/topic if needed. Serving separates retrieval (stateless, cache hot queries) from generation. Updates are incremental: Delta Sync-style change capture re-embeds only changed documents, with index versioning so a bad deploy rolls back. And the eval harness scales with it — a growing labeled set, sampled production queries reviewed for labeling, Recall@k tracked per index version in MLflow. The failure modes are the ones I already manage: skew, stale partitions, silent schema drift — RAG adds embedding-model versioning to that list.

## 12. Cosine similarity vs dot product vs Euclidean — does it matter?

With L2-normalized vectors, cosine similarity and dot product rank identically, and Euclidean distance is a monotone transform of both — so the practical answer is: normalize embeddings and use cosine/dot, which is what my store does (normalized rows, dot product = cosine). The choice matters when vectors aren't normalized (dot product then rewards magnitude, which for TF-IDF-ish vectors can encode term frequency signal) and for index configuration: the index's operator class must match the distance you query with (`vector_cosine_ops` in my pgvector DDL), or the index silently goes unused.

## 13. What breaks in production RAG that demos don't show?

Stale indexes (documents updated, vectors not — confident answers from last quarter's policy). Embedding-model drift (re-embedding half the corpus with a new model version). Chunking pathologies on real documents: tables shredded into nonsense, headers/footers polluting every chunk, OCR garbage. Permission leakage — retrieval ignoring document-level ACLs is a security incident, not a quality bug. Cost blowups from re-embedding everything nightly. And evaluation decay: the labeled set stops resembling real user questions. My mitigations come from data engineering: content-hash change detection, versioned indexes with rollback, ingestion validation gates with quarantine (the same shift-left pattern I use for pipelines), metadata-based ACL filters enforced before ranking, and a living eval set fed by real query logs.

## 14. You don't have production RAG experience. Why should we trust you with this?

Straight answer: my production experience is data engineering — Databricks/PySpark pipelines, Delta Lake, data-quality gates, orchestration — and RAG's hard problems are data problems: ingestion contracts, chunking as a transformation, embedding pipelines, index freshness, access control, and evaluation harnesses. I built this system end to end to prove the RAG-specific layer on top of that foundation: two embedding providers, pgvector with HNSW, filtered retrieval, cited answers, and measured Recall@k/MRR instead of demo screenshots. On your stack the store becomes Databricks Vector Search with Delta Sync and Unity Catalog governance — the platform I already build on. What I bring is exactly what production RAG usually lacks: pipeline discipline applied to retrieval.

## 15. How would you improve this project's retrieval quality next?

In order, each validated on the eval set: (1) switch to the dense embedder and compare — the one rank-2 miss is a vocabulary case semantics should fix; (2) add hybrid search (BM25 + dense, RRF fusion) for exact-term queries; (3) add a cross-encoder reranker over the top 20; (4) tune chunk size/overlap with a small sweep; (5) grow the eval set from real questions and add graded relevance for nDCG. I'd stop when Recall@1 plateaus and shift effort to generation-side faithfulness evaluation — the same "measure, fix the binding constraint, re-measure" loop as pipeline optimization.

---

## Quick-fire definitions

- **Embedding** — a dense vector representing text meaning; similar meanings → nearby vectors.
- **ANN** — approximate nearest neighbors; trades a little recall for large speed/memory gains.
- **Recall@k** — fraction of questions whose expected source appears in the top k results.
- **MRR** — mean reciprocal rank; average of 1/rank of the first correct result.
- **Grounding** — constraining generation to retrieved evidence, with citations.
- **Delta Sync index** — Databricks Vector Search index that incrementally syncs vectors from a Delta table.
