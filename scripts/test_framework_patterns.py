#!/usr/bin/env python3
"""Framework wire-protocol compatibility harness for Rudis.

Exercises the real-world Redis command and Lua script patterns used by:
  1. BullMQ (multi-key Lua enqueue, worker claim, Streams events, delayed ZSet)
  2. Sidekiq (MULTI/EXEC queue push, BRPOP, retry ZSet, worker heartbeat Hash+TTL)
  3. Celery (Redis broker LPUSH/BRPOP, SETEX result backend, Pub/Sub notify)
  4. Spring Data Redis / Lettuce (@Cacheable SET PX/MGET/SCAN, Redlock Lua release)
  5. Django django-redis (cache.add SET NX PX, INCRBY, SCAN+UNLINK pattern delete)
  6. Lua Rate Limiters (sliding-window ZSet + token-bucket Hash via EVALSHA)

Runs against a live 4-shard Rudis server (zero external Python dependencies).
"""

import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
RUDIS_BIN = os.environ.get("RUDIS_BIN", str(REPO_ROOT / "target/release/rudis"))
PORT = int(os.environ.get("FW_TEST_PORT", "6419"))


def resp_encode(*args) -> bytes:
    out = [f"*{len(args)}\r\n".encode()]
    for a in args:
        b = a if isinstance(a, bytes) else str(a).encode()
        out.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
    return b"".join(out)


class RespClient:
    def __init__(self, port: int, timeout: float = 10.0):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock.settimeout(timeout)
        self.rfile = self.sock.makefile("rb", buffering=65536)

    def close(self) -> None:
        for obj in (self.rfile, self.sock):
            try:
                obj.close()
            except Exception:
                pass

    def read_resp(self):
        line = self.rfile.readline()
        if not line:
            raise ConnectionError("EOF")
        p = line[:1]
        body = line[1:-2]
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
            data = self.rfile.read(n)
            self.rfile.read(2)
            return data.decode("utf-8", errors="replace")
        if p == b"*":
            n = int(body)
            if n < 0:
                return None
            return [self.read_resp() for _ in range(n)]
        raise RuntimeError(f"Unexpected RESP: {line!r}")

    def cmd(self, *args):
        self.sock.sendall(resp_encode(*args))
        return self.read_resp()


def wait_ping(port: int, timeout_s: float = 15.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            c = RespClient(port, timeout=1.0)
            if c.cmd("PING") == "PONG":
                c.close()
                return
            c.close()
        except Exception:
            pass
        time.sleep(0.1)
    raise RuntimeError(f"Rudis did not start on port {port}")


def test_bullmq(c: RespClient) -> None:
    # BullMQ uses {prefix:queue} hash tags so all queue keys share a slot/shard.
    enqueue_lua = """
    local jobKey = KEYS[1]
    local waitKey = KEYS[2]
    local eventsKey = KEYS[3]
    local jobId = ARGV[1]
    local payload = ARGV[2]
    redis.call('HSET', jobKey, 'name', 'send-email', 'data', payload, 'attempts', '0')
    redis.call('RPUSH', waitKey, jobId)
    redis.call('XADD', eventsKey, '*', 'event', 'waiting', 'jobId', jobId)
    return jobId
    """
    claim_lua = """
    local waitKey = KEYS[1]
    local activeKey = KEYS[2]
    local jobKey = KEYS[3]
    local jobId = redis.call('LMOVE', waitKey, activeKey, 'LEFT', 'RIGHT')
    if not jobId then return nil end
    redis.call('HSET', jobKey, 'processedOn', ARGV[1])
    return jobId
    """
    sha_enq = c.cmd("SCRIPT", "LOAD", enqueue_lua)
    sha_clm = c.cmd("SCRIPT", "LOAD", claim_lua)

    jid = c.cmd(
        "EVALSHA", sha_enq, "3",
        "bull:{emails}:1", "bull:{emails}:wait", "bull:{emails}:events",
        "1", '{"to":"a@example.com"}',
    )
    assert jid == "1", f"expected job id 1, got {jid}"

    claimed = c.cmd(
        "EVALSHA", sha_clm, "3",
        "bull:{emails}:wait", "bull:{emails}:active", "bull:{emails}:1",
        "1700000000000",
    )
    assert claimed == "1", f"expected claimed job 1, got {claimed}"
    assert c.cmd("HGET", "bull:{emails}:1", "processedOn") == "1700000000000"
    assert c.cmd("XLEN", "bull:{emails}:events") == 1

    # Delayed job ZSet + BZPOPMIN
    assert c.cmd("ZADD", "bull:{emails}:delayed", "100", "job:2") == 1
    popped = c.cmd("BZPOPMIN", "bull:{emails}:delayed", "1")
    assert popped == ["bull:{emails}:delayed", "job:2", "100"], f"unexpected BZPOPMIN: {popped}"


def test_sidekiq(c: RespClient) -> None:
    # Sidekiq atomic enqueue via MULTI/EXEC
    assert c.cmd("MULTI") == "OK"
    assert c.cmd("SADD", "sidekiq:queues", "default") == "QUEUED"
    assert c.cmd("LPUSH", "sidekiq:queue:default", '{"class":"HardWorker","jid":"abc123"}') == "QUEUED"
    res = c.cmd("EXEC")
    assert res == [1, 1], f"unexpected Sidekiq EXEC: {res}"

    # Worker BRPOP
    popped = c.cmd("BRPOP", "sidekiq:queue:default", "1")
    assert popped[0] == "sidekiq:queue:default" and "abc123" in popped[1]

    # Retry set (ZADD + ZRANGEBYSCORE + ZREM)
    assert c.cmd("ZADD", "sidekiq:retry", "1700000010", '{"jid":"abc123"}') == 1
    due = c.cmd("ZRANGEBYSCORE", "sidekiq:retry", "-inf", "1700000020", "LIMIT", "0", "10")
    assert len(due) == 1
    assert c.cmd("ZREM", "sidekiq:retry", due[0]) == 1

    # Process heartbeat hash + EXPIRE
    assert c.cmd("HSET", "sidekiq:proc:1", "busy", "2", "beat", "1700000015") == 2
    assert c.cmd("EXPIRE", "sidekiq:proc:1", "60") == 1
    assert c.cmd("TTL", "sidekiq:proc:1") > 0


def test_celery(c: RespClient) -> None:
    # Broker queue push + pop + SETEX result + Pub/Sub notification
    assert c.cmd("LPUSH", "celery", '{"id":"task-42","task":"proj.add"}') == 1
    item = c.cmd("BRPOP", "celery", "1")
    assert item[0] == "celery" and "task-42" in item[1]

    assert c.cmd("SETEX", "celery-task-meta-task-42", "300", '{"status":"SUCCESS","result":7}') == "OK"
    assert "SUCCESS" in c.cmd("GET", "celery-task-meta-task-42")

    # Pub/Sub result channel delivery
    sub = RespClient(PORT)
    try:
        sub_ack = sub.cmd("SUBSCRIBE", "celery-task-meta-task-42")
        assert sub_ack[0] == "subscribe"
        n = c.cmd("PUBLISH", "celery-task-meta-task-42", '{"status":"SUCCESS"}')
        assert n == 1
        msg = sub.read_resp()
        assert msg == ["message", "celery-task-meta-task-42", '{"status":"SUCCESS"}']
    finally:
        sub.close()


def test_spring_data_redis(c: RespClient) -> None:
    # @Cacheable SET PX + MGET + SCAN + Redlock Lua compare-and-delete
    assert c.cmd("SET", "spring:users::1", '{"name":"Alice"}', "PX", "60000") == "OK"
    assert c.cmd("SET", "spring:users::2", '{"name":"Bob"}', "PX", "60000") == "OK"
    vals = c.cmd("MGET", "spring:users::1", "spring:users::2", "spring:users::3")
    assert vals == ['{"name":"Alice"}', '{"name":"Bob"}', None]
    assert c.cmd("PTTL", "spring:users::1") > 0

    # Atomic lock acquire + Lua compare-and-delete
    assert c.cmd("SET", "spring:lock:order:9", "token-xyz", "NX", "PX", "30000") == "OK"
    assert c.cmd("SET", "spring:lock:order:9", "other-tok", "NX", "PX", "30000") is None
    unlock_lua = """
    if redis.call('GET', KEYS[1]) == ARGV[1] then
        return redis.call('DEL', KEYS[1])
    else
        return 0
    end
    """
    assert c.cmd("EVAL", unlock_lua, "1", "spring:lock:order:9", "wrong-tok") == 0
    assert c.cmd("EVAL", unlock_lua, "1", "spring:lock:order:9", "token-xyz") == 1


def test_django_redis(c: RespClient) -> None:
    # cache.add (SET NX PX), cache.incr, cache.delete_pattern (SCAN + UNLINK)
    assert c.cmd("SET", ":1:dj:counter", "10", "NX", "PX", "60000") == "OK"
    assert c.cmd("SET", ":1:dj:counter", "99", "NX", "PX", "60000") is None
    assert c.cmd("INCRBY", ":1:dj:counter", "5") == 15

    for i in range(5):
        assert c.cmd("SET", f":1:dj:page:{i}", f"html-{i}", "EX", "60") == "OK"

    found = []
    cursor = "0"
    while True:
        cursor, batch = c.cmd("SCAN", cursor, "MATCH", ":1:dj:page:*", "COUNT", "100")
        found.extend(batch)
        if cursor == "0":
            break
    assert len(found) == 5, f"expected 5 django keys, got {found}"
    assert c.cmd("UNLINK", *found) == 5


def test_lua_rate_limiters(c: RespClient) -> None:
    # 1) Sliding-window ZSet rate limiter (limit = 3 per 1000 ms)
    sw_lua = """
    local key = KEYS[1]
    local now = tonumber(ARGV[1])
    local window = tonumber(ARGV[2])
    local limit = tonumber(ARGV[3])
    local member = ARGV[4]
    redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window)
    local cnt = redis.call('ZCARD', key)
    if cnt < limit then
        redis.call('ZADD', key, now, member)
        redis.call('PEXPIRE', key, window)
        return 1
    end
    return 0
    """
    sha_sw = c.cmd("SCRIPT", "LOAD", sw_lua)
    assert c.cmd("EVALSHA", sha_sw, "1", "rl:sw:user:1", "10000", "1000", "3", "req-1") == 1
    assert c.cmd("EVALSHA", sha_sw, "1", "rl:sw:user:1", "10100", "1000", "3", "req-2") == 1
    assert c.cmd("EVALSHA", sha_sw, "1", "rl:sw:user:1", "10200", "1000", "3", "req-3") == 1
    assert c.cmd("EVALSHA", sha_sw, "1", "rl:sw:user:1", "10300", "1000", "3", "req-4") == 0
    # After window slides past req-1, req-5 is allowed
    assert c.cmd("EVALSHA", sha_sw, "1", "rl:sw:user:1", "11050", "1000", "3", "req-5") == 1

    # 2) Token-bucket Hash rate limiter
    tb_lua = """
    local key = KEYS[1]
    local cap = tonumber(ARGV[1])
    local cost = tonumber(ARGV[2])
    local cur = tonumber(redis.call('HGET', key, 'tokens'))
    if cur == nil then cur = cap end
    if cur < cost then return 0 end
    redis.call('HSET', key, 'tokens', tostring(cur - cost))
    redis.call('PEXPIRE', key, 60000)
    return 1
    """
    sha_tb = c.cmd("SCRIPT", "LOAD", tb_lua)
    assert c.cmd("EVALSHA", sha_tb, "1", "rl:tb:api:9", "2", "1") == 1
    assert c.cmd("EVALSHA", sha_tb, "1", "rl:tb:api:9", "2", "1") == 1
    assert c.cmd("EVALSHA", sha_tb, "1", "rl:tb:api:9", "2", "1") == 0


def main() -> int:
    tests = [
        ("BullMQ (Node.js queue)", test_bullmq),
        ("Sidekiq (Ruby queue)", test_sidekiq),
        ("Celery (Python broker/backend)", test_celery),
        ("Spring Data Redis / Lettuce", test_spring_data_redis),
        ("Django django-redis cache", test_django_redis),
        ("Lua Rate Limiters (Sliding Window + Token Bucket)", test_lua_rate_limiters),
    ]
    with tempfile.TemporaryDirectory(prefix="rudis-fw-compat-") as tmpdir:
        proc = subprocess.Popen(
            [
                RUDIS_BIN,
                "--port", str(PORT),
                "--threads", "4",
                "--aof", "false",
                "--protected-mode", "no",
                "--no-pin",
            ],
            cwd=tmpdir,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            wait_ping(PORT)
            c = RespClient(PORT)
            try:
                for name, fn in tests:
                    fn(c)
                    print(f"  [PASS] {name}")
            finally:
                c.close()
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)

    print(f"\nAll {len(tests)}/{len(tests)} framework pattern suites PASSED!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
