"""Heading-aware markdown chunking.

Strategy (documented in README):
- Split each markdown file on headings (``#``, ``##``) so a chunk never
  spans two sections. Section boundaries are semantic boundaries.
- Within a section, pack paragraphs into chunks of at most
  ``max_chars`` characters.
- Consecutive chunks from the same section overlap by ``overlap_chars``
  characters so a fact that straddles a boundary is still retrievable.
- Every chunk carries metadata: doc_id, title, topic, section heading,
  chunk index, and source path. Metadata enables filtered search
  (e.g. topic=quality) and precise citations.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class Chunk:
    chunk_id: str
    doc_id: str
    title: str
    topic: str
    section: str
    text: str
    source_path: str
    chunk_index: int = 0
    metadata: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {
            "chunk_id": self.chunk_id,
            "doc_id": self.doc_id,
            "title": self.title,
            "topic": self.topic,
            "section": self.section,
            "text": self.text,
            "source_path": self.source_path,
            "chunk_index": self.chunk_index,
        }


def parse_front_matter(raw: str) -> tuple[dict, str]:
    """Parse the small YAML-style front matter used by the corpus."""
    meta: dict = {}
    if raw.startswith("---"):
        end = raw.find("---", 3)
        if end != -1:
            for line in raw[3:end].strip().splitlines():
                if ":" in line:
                    k, v = line.split(":", 1)
                    meta[k.strip()] = v.strip()
            raw = raw[end + 3 :]
    return meta, raw.strip()


def split_sections(body: str) -> list[tuple[str, str]]:
    """Return (heading, text) pairs. Text before the first heading is
    attached to an 'Introduction' section."""
    sections: list[tuple[str, str]] = []
    heading = "Introduction"
    buf: list[str] = []
    for line in body.splitlines():
        m = re.match(r"^(#{1,3})\s+(.*)$", line)
        if m:
            if buf and "".join(buf).strip():
                sections.append((heading, "\n".join(buf).strip()))
            heading = m.group(2).strip()
            buf = []
        else:
            buf.append(line)
    if buf and "".join(buf).strip():
        sections.append((heading, "\n".join(buf).strip()))
    return sections


def chunk_section(text: str, max_chars: int = 900, overlap_chars: int = 150) -> list[str]:
    """Pack paragraphs into <= max_chars chunks with character overlap."""
    paragraphs = [p.strip() for p in re.split(r"\n\s*\n", text) if p.strip()]
    chunks: list[str] = []
    current = ""
    for para in paragraphs:
        candidate = f"{current}\n\n{para}".strip() if current else para
        if len(candidate) <= max_chars:
            current = candidate
            continue
        if current:
            chunks.append(current)
            tail = current[-overlap_chars:] if overlap_chars else ""
            current = f"{tail}\n\n{para}".strip() if tail else para
        else:
            # Single paragraph longer than max_chars: hard-split with overlap.
            start = 0
            step = max(max_chars - overlap_chars, 1)
            while start < len(para):
                chunks.append(para[start : start + max_chars])
                start += step
            current = ""
    if current:
        chunks.append(current)
    return chunks


def chunk_markdown_file(path: Path, max_chars: int = 900, overlap_chars: int = 150) -> list[Chunk]:
    raw = path.read_text(encoding="utf-8")
    meta, body = parse_front_matter(raw)
    doc_id = path.stem
    title = meta.get("title", doc_id)
    topic = meta.get("topic", "general")
    chunks: list[Chunk] = []
    idx = 0
    for heading, section_text in split_sections(body):
        # Prefix the heading so the embedded text keeps its context.
        for piece in chunk_section(section_text, max_chars, overlap_chars):
            text = f"{heading}. {piece}" if heading != "Introduction" else piece
            chunks.append(
                Chunk(
                    chunk_id=f"{doc_id}::{idx}",
                    doc_id=doc_id,
                    title=title,
                    topic=topic,
                    section=heading,
                    text=text,
                    source_path=str(path),
                    chunk_index=idx,
                )
            )
            idx += 1
    return chunks


def load_corpus(corpus_dir: Path, max_chars: int = 900, overlap_chars: int = 150) -> list[Chunk]:
    chunks: list[Chunk] = []
    for path in sorted(corpus_dir.glob("*.md")):
        chunks.extend(chunk_markdown_file(path, max_chars, overlap_chars))
    return chunks
