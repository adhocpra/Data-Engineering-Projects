"""FastAPI retrieval service.

    uvicorn rag.app:app --port 8000

Endpoints:
    GET  /health                 index stats
    GET  /search?q=&k=&topic=    semantic search with metadata filters
    POST /ask  {"question": ...} retrieval + cited extractive answer
"""
from __future__ import annotations

import os
from pathlib import Path

from fastapi import FastAPI, Query
from pydantic import BaseModel

from .retrieval import Retriever

ROOT = Path(__file__).resolve().parent.parent
INDEX_DIR = Path(os.environ.get("RAG_INDEX_DIR", ROOT / "index"))

app = FastAPI(title="DE Knowledge RAG", version="1.0.0")
_retriever: Retriever | None = None


def retriever() -> Retriever:
    global _retriever
    if _retriever is None:
        _retriever = Retriever(INDEX_DIR)
    return _retriever


class AskRequest(BaseModel):
    question: str
    k: int = 4
    topic: str | None = None


@app.get("/health")
def health() -> dict:
    r = retriever()
    return {
        "status": "ok",
        "chunks": len(r.store.chunks),
        "documents": len({c.doc_id for c in r.store.chunks}),
        "embedder": r.embedder_kind,
    }


@app.get("/search")
def search(
    q: str = Query(..., min_length=1),
    k: int = Query(5, ge=1, le=20),
    topic: str | None = None,
    doc_id: str | None = None,
) -> dict:
    hits = retriever().search(q, k=k, topic=topic, doc_id=doc_id)
    return {"query": q, "results": [h.to_dict() for h in hits]}


@app.post("/ask")
def ask(req: AskRequest) -> dict:
    return retriever().ask(req.question, k=req.k, topic=req.topic)
