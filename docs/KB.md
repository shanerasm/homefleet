# Shared knowledge base — the "use what you own" pattern

Most fleets bolt on a vector DB (Chroma/Qdrant/Weaviate) and an embedding
pipeline. Don't. If you run Unsloth Studio (or anything with built-in RAG),
you already have: knowledge bases, document ingestion, linked-folder auto-sync,
local embeddings, and an HTTP API.

## Architecture (validated against Chroma-on-NAS and per-node-local alternatives)

```
NAS share /kb  ←— source of truth: all documents, organized by domain
      |  (NFS/SMB mount)
Studio (one node) ←— the indexer + query endpoint
      |               KB linked to the share, local embedding model
      +-- all nodes query one stable HTTP endpoint
      +-- standby node: mirror KB on the same share, reindex in <1h
```

Rules:
1. **Writers write files, never index entries.** Any node drops docs into the
   share; the linked folder auto-syncs.
2. **One indexer.** More indexes = divergence bugs. The standby exists for
   failover, not load balancing.
3. **The index is disposable.** Source docs + cheap local embeddings mean a
   full reindex is minutes, not a migration project. Back up the share
   (you already back up the NAS); don't back up the vector store.
4. **Fallback**: if the indexer node is down, agents grep the raw share.
   Ugly but alive.

## Why not a vector DB container?
A standalone Chroma/Qdrant still needs an embedder — which is the Studio.
So you keep the same SPOF and add a container, an API to learn, and a second
backup story. The Studio-linked-folder pattern has zero new containers.

## Query kit
Any node: `POST /api/auth/login` -> `GET /api/rag/knowledge-bases` -> query.
bge-small-class embeddings are ~free on any node with 4GB RAM.
