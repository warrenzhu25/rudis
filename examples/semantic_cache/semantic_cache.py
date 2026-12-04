#!/usr/bin/env python3
"""LLM Semantic Cache example backed by Rudis native HNSW vector search.

Uses zero external dependencies (Python stdlib only) to demonstrate:
  1. Creating a multi-shard HNSW index (`FT.CREATE ... VECTOR HNSW`)
  2. Storing prompt/response pairs with FLOAT32 embeddings and TTLs
  3. Sub-millisecond semantic cache lookup (`FT.SEARCH ... [KNN 1 ...]`)
     with optional TAG pre-filtering (`@model:{...}`)

Usage:
  rudis --port 6379 --threads 4 --enable-experimental-commands yes
  python3 examples/semantic_cache/semantic_cache.py --port 6379
"""

from __future__ import annotations

import argparse
import hashlib
import math
import socket
import struct
import time


class RespClient:
    def __init__(self, host: str, port: int, timeout: float = 5.0):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.rfile = self.sock.makefile("rb")

    def close(self) -> None:
        self.rfile.close()
        self.sock.close()

    def cmd(self, *args: object):
        parts = [f"*{len(args)}\r\n".encode()]
        for a in args:
            b = a if isinstance(a, bytes) else str(a).encode()
            parts.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
        self.sock.sendall(b"".join(parts))
        return self._read()

    def _read(self):
        line = self.rfile.readline()
        if not line:
            raise ConnectionError("EOF")
        p, body = line[:1], line[1:].rstrip(b"\r\n")
        if p == b"+":
            return body.decode("utf-8", errors="replace")
        if p == b"-":
            raise RuntimeError(body.decode("utf-8", errors="replace"))
        if p == b":":
            return int(body)
        if p == b"$":
            n = int(body)
            if n < 0:
                return None
            return self.rfile.read(n + 2)[:-2].decode("utf-8", errors="replace")
        if p == b"*":
            n = int(body)
            if n < 0:
                return None
            return [self._read() for _ in range(n)]
        raise RuntimeError(f"unexpected RESP prefix: {line!r}")


def toy_embed(text: str, dim: int = 64) -> list[float]:
    """Deterministic unit-norm bag-of-trigrams embedding for local demos.

    In production, replace with OpenAI / SentenceTransformers / vLLM embeddings.
    """
    vec = [0.0] * dim
    norm_text = " ".join(text.lower().split())
    grams = [norm_text[i : i + 3] for i in range(max(1, len(norm_text) - 2))]
    for g in grams:
        h = int.from_bytes(hashlib.blake2b(g.encode(), digest_size=4).digest(), "little")
        idx = h % dim
        sign = 1.0 if (h & (1 << 31)) == 0 else -1.0
        vec[idx] += sign
    norm = math.sqrt(sum(x * x for x in vec)) or 1.0
    return [x / norm for x in vec]


def pack_f32(vec: list[float]) -> bytes:
    return struct.pack(f"<{len(vec)}f", *vec)


class SemanticCache:
    def __init__(self, host: str, port: int, dim: int = 64, max_distance: float = 0.25):
        self.client = RespClient(host, port)
        self.dim = dim
        self.max_distance = max_distance
        self.index = "idx:llm_cache"
        self.prefix = "llm:"

    def setup_index(self) -> None:
        try:
            self.client.cmd("FT.DROPINDEX", self.index)
        except RuntimeError:
            pass
        self.client.cmd(
            "FT.CREATE",
            self.index,
            "ON",
            "HASH",
            "PREFIX",
            "1",
            self.prefix,
            "SCHEMA",
            "prompt",
            "TEXT",
            "model",
            "TAG",
            "embedding",
            "VECTOR",
            "HNSW",
            "6",
            "TYPE",
            "FLOAT32",
            "DIM",
            str(self.dim),
            "DISTANCE_METRIC",
            "COSINE",
        )

    def put(
        self,
        key_id: str,
        prompt: str,
        response: str,
        embedding: list[float],
        model: str = "gpt4o",
        ttl_sec: int = 3600,
    ) -> None:
        key = f"{self.prefix}{key_id}"
        emb_csv = ", ".join(f"{x:.6f}" for x in embedding)
        self.client.cmd(
            "HSET",
            key,
            "prompt",
            prompt,
            "response",
            response,
            "model",
            model,
            "embedding",
            emb_csv,
        )
        if ttl_sec > 0:
            self.client.cmd("EXPIRE", key, str(ttl_sec))

    def lookup(self, embedding: list[float], model: str | None = None):
        flt = f"@model:{{{model}}}" if model else "*"
        query = f"{flt}=>[KNN 1 @embedding $vec]"
        res = self.client.cmd(
            "FT.SEARCH",
            self.index,
            query,
            "PARAMS",
            "2",
            "vec",
            pack_f32(embedding),
            "WITHSCORES",
            "NOCONTENT",
        )
        # Response: [total_hits, key, score_str, ...]
        if not isinstance(res, list) or len(res) < 3 or res[0] == 0:
            return None
        key = res[1]
        score = float(res[2])
        # Rudis HNSW returns cosine distance (smaller = closer) or similarity;
        # fetch cached response and return (key, score, response).
        resp = self.client.cmd("HGET", key, "response")
        return key, score, resp

    def close(self) -> None:
        self.client.close()


def main() -> int:
    ap = argparse.ArgumentParser(description="Rudis LLM Semantic Cache demo & benchmark")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=6379)
    ap.add_argument("--dim", type=int, default=64)
    ap.add_argument("--corpus", type=int, default=500, help="Number of cached prompts to seed")
    ap.add_argument("--queries", type=int, default=200, help="Number of lookup queries to time")
    args = ap.parse_args()

    cache = SemanticCache(args.host, args.port, dim=args.dim)
    try:
        cache.setup_index()

        # Seed a few recognizable prompts plus synthetic corpus entries
        samples = [
            ("q1", "How does thread-per-core architecture improve Redis latency?", "Each core owns its shard with no global lock.", "gpt4o"),
            ("q2", "How do I configure TLS hot reload in Rudis?", "Send SIGHUP to reload TLS certificates without dropping connections.", "gpt4o"),
            ("q3", "What is the best way to offload vLLM KV cache?", "Store 1-4 MB KV tensor blocks in Rudis with NVMe tiering.", "claude"),
        ]
        for kid, prompt, resp, model in samples:
            cache.put(kid, prompt, resp, toy_embed(prompt, args.dim), model=model)

        for i in range(args.corpus):
            prompt = f"Explain distributed consensus protocol variant #{i} for cluster failover"
            cache.put(
                f"bulk:{i}",
                prompt,
                f"Cached answer for variant #{i}",
                toy_embed(prompt, args.dim),
                model="gpt4o" if i % 2 == 0 else "claude",
            )

        # Semantic near-duplicate query
        q_text = "How does thread-per-core architecture reduce Redis tail latency?"
        hit = cache.lookup(toy_embed(q_text, args.dim), model="gpt4o")
        print(f"Query:   {q_text}")
        print(f"Hit:     {hit}")
        assert hit is not None and hit[0] == "llm:q1", f"expected llm:q1, got {hit}"

        # Latency benchmark
        latencies_ms = []
        q_emb = toy_embed(q_text, args.dim)
        for _ in range(args.queries):
            t0 = time.perf_counter()
            cache.lookup(q_emb, model="gpt4o")
            latencies_ms.append((time.perf_counter() - t0) * 1000.0)
        latencies_ms.sort()
        p50 = latencies_ms[len(latencies_ms) // 2]
        p99 = latencies_ms[int(len(latencies_ms) * 0.99)]
        print(
            f"Benchmark ({args.corpus + len(samples)} indexed vectors, dim={args.dim}, "
            f"{args.queries} KNN+TAG queries): p50={p50:.2f} ms, p99={p99:.2f} ms"
        )
        return 0
    finally:
        cache.close()


if __name__ == "__main__":
    raise SystemExit(main())
