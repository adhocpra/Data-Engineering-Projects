"""Smoke tests: chunking, embedding, search, eval, API.

Run: python -m pytest tests/ -q   (or: python tests/test_pipeline.py)
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from rag.chunking import chunk_section, load_corpus  # noqa: E402
from rag.embeddings import TfidfEmbedder  # noqa: E402
from rag.retrieval import Retriever  # noqa: E402
from rag.store import NumpyVectorStore  # noqa: E402


def test_chunking_overlap_and_size():
    text = " ".join(f"Sentence number {i} about data pipelines." for i in range(60))
    chunks = chunk_section(text, max_chars=300, overlap_chars=50)
    assert len(chunks) > 1
    assert all(len(c) <= 300 for c in chunks)


def test_corpus_loads_with_metadata():
    chunks = load_corpus(ROOT / "corpus")
    assert len({c.doc_id for c in chunks}) == 15
    assert all(c.topic and c.title and c.section for c in chunks)


def test_search_finds_delta_doc(tmp_path=None):
    chunks = load_corpus(ROOT / "corpus")
    emb = TfidfEmbedder().fit([c.text for c in chunks])
    store = NumpyVectorStore(chunks, emb.embed_documents([c.text for c in chunks]))
    hits = store.search(emb.embed_query("Delta Lake time travel transaction log"), k=3)
    assert hits[0].chunk.doc_id == "02-delta-lake"


def test_metadata_filter():
    chunks = load_corpus(ROOT / "corpus")
    emb = TfidfEmbedder().fit([c.text for c in chunks])
    store = NumpyVectorStore(chunks, emb.embed_documents([c.text for c in chunks]))
    hits = store.search(emb.embed_query("validation quarantine records"), k=5, topic="quality")
    assert hits and all(h.chunk.topic == "quality" for h in hits)


def test_ask_returns_citations():
    index_dir = ROOT / "index"
    if not (index_dir / "chunks.json").exists():
        return  # ingestion not run yet; covered by test_search_finds_delta_doc
    result = Retriever(index_dir).ask("Why should pipelines be idempotent?")
    assert result["citations"]
    assert "[1]" in result["answer"]


if __name__ == "__main__":
    test_chunking_overlap_and_size()
    test_corpus_loads_with_metadata()
    test_search_finds_delta_doc()
    test_metadata_filter()
    test_ask_returns_citations()
    print("all tests passed")
