---
title: Vector Search and Retrieval-Augmented Generation
topic: ai
---
# Vector Search and Retrieval-Augmented Generation
Vector search finds text by meaning instead of exact keywords. An embedding model converts each chunk of text into a dense vector of numbers; chunks about similar topics land near each other in vector space. A query is embedded the same way, and nearest-neighbor search returns the chunks whose vectors are closest, usually by cosine similarity.
## How RAG works
Retrieval-augmented generation (RAG) pairs retrieval with generation. Documents are chunked, embedded, and indexed in a vector store. At question time, the system retrieves the most relevant chunks and passes them to a language model as context, so the answer is grounded in your documents instead of the model's memory. Citations back to source chunks make answers auditable.
## Chunking and evaluation
Chunking strategy drives quality: chunks that are too large dilute relevance, chunks that are too small lose context. Heading-aware chunking with modest overlap is a strong default. Evaluate retrieval with recall at k and mean reciprocal rank on a labeled question set before tuning anything else; if the right chunk is not retrieved, no generator can save the answer.
