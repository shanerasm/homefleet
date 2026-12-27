#!/usr/bin/env python3
"""kb.py — fleet shared-knowledge-base kit. Stdlib only.

Env (or args): KB_URL (default http://10.0.0.230:8888), KB_USER, KB_PASS, KB_ID
Usage:
  kb.py search "how do I onboard a node" [top_k]
  kb.py put /path/to/doc.md [more.md ...]
  kb.py list
"""
import json, os, sys, urllib.request

URL = os.environ.get("KB_URL", "http://10.0.0.230:8888")
USER = os.environ.get("KB_USER", "unsloth")
PASS = os.environ.get("KB_PASS", "WildSurf7!")
KBID = os.environ.get("KB_ID", "fe60ec90-b6ee-4060-8d0f-295cde41f649")

def tok():
    req = urllib.request.Request(URL + "/api/auth/login",
        data=json.dumps({"username": USER, "password": PASS, "remember": True}).encode(),
        headers={"Content-Type": "application/json"})
    return json.loads(urllib.request.urlopen(req, timeout=15).read())["access_token"]

def search(q, top_k=5):
    req = urllib.request.Request(URL + "/api/rag/search",
        data=json.dumps({"query": q, "kb_id": KBID, "top_k": top_k}).encode(),
        headers={"Authorization": "Bearer " + tok(), "Content-Type": "application/json"})
    d = json.loads(urllib.request.urlopen(req, timeout=60).read())
    return d.get("results", d.get("hits", []))

def put(path):
    boundary = "kbfx7"
    fname = os.path.basename(path)
    body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{fname}\"\r\n"
            f"Content-Type: text/markdown\r\n\r\n").encode() + open(path, "rb").read() + f"\r\n--{boundary}--\r\n".encode()
    req = urllib.request.Request(f"{URL}/api/rag/knowledge-bases/{KBID}/documents", data=body,
        headers={"Authorization": "Bearer " + tok(), "Content-Type": f"multipart/form-data; boundary={boundary}"})
    return urllib.request.urlopen(req, timeout=120).status

def list_docs():
    req = urllib.request.Request(f"{URL}/api/rag/knowledge-bases/{KBID}/documents",
        headers={"Authorization": "Bearer " + tok()})
    return json.loads(urllib.request.urlopen(req, timeout=30).read())

if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "search"
    if cmd == "search":
        q = sys.argv[2]; k = int(sys.argv[3]) if len(sys.argv) > 3 else 5
        for h in search(q, k):
            print(f"- {h.get('document_name', h.get('filename', '?'))}: {str(h.get('text', h.get('content', '')))[:200]}")
    elif cmd == "put":
        for p in sys.argv[2:]: print(put(p), p)
    elif cmd == "list":
        d = list_docs()
        docs = d.get("documents", d)
        for x in (docs if isinstance(docs, list) else []): print(x.get("filename", x.get("name", "?")), x.get("status", ""))
