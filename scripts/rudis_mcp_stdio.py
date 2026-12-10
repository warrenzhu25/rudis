#!/usr/bin/env python3
"""Zero-dependency MCP stdio-to-RESP bridge for Rudis.

Reads newline-delimited JSON-RPC 2.0 messages from stdin, forwards each request
to a Rudis instance via `MCP.RPC <json>`, and writes the JSON-RPC 2.0 response
to stdout. JSON-RPC notifications (messages without an `id` field) are ignored
on stdout per the MCP stdio transport specification.

Usage:
    python3 scripts/rudis_mcp_stdio.py --host 127.0.0.1 --port 6379
    RUDIS_HOST=127.0.0.1 RUDIS_PORT=6379 python3 scripts/rudis_mcp_stdio.py
"""

import argparse
import json
import os
import socket
import sys


def encode_resp2_array(parts):
    out = [f"*{len(parts)}\r\n".encode("ascii")]
    for part in parts:
        data = part.encode("utf-8") if isinstance(part, str) else part
        out.append(f"${len(data)}\r\n".encode("ascii"))
        out.append(data)
        out.append(b"\r\n")
    return b"".join(out)


def read_line(rfile):
    line = rfile.readline()
    if not line:
        raise EOFError("Connection closed by Rudis")
    if line.endswith(b"\r\n"):
        return line[:-2]
    if line.endswith(b"\n"):
        return line[:-1]
    return line


def read_resp_reply(rfile):
    """Read a single RESP2/RESP3 reply frame and return (is_error, payload_str)."""
    line = read_line(rfile)
    if not line:
        raise EOFError("Empty RESP reply")
    prefix = line[:1]
    rest = line[1:]

    if prefix == b"$":
        length = int(rest)
        if length < 0:
            return False, ""
        data = rfile.read(length)
        if len(data) < length:
            raise EOFError("Truncated RESP bulk string")
        # Consume trailing CRLF
        rfile.read(2)
        return False, data.decode("utf-8", errors="replace")
    if prefix == b"+":
        return False, rest.decode("utf-8", errors="replace")
    if prefix == b"-":
        return True, rest.decode("utf-8", errors="replace")
    if prefix == b":":
        return False, rest.decode("ascii", errors="replace")
    return True, f"Unexpected RESP reply prefix: {prefix!r}"


class RudisRpcClient:
    def __init__(self, host, port, timeout=10.0):
        self.host = host
        self.port = port
        self.timeout = timeout
        self.sock = None
        self.rfile = None

    def close(self):
        if self.rfile is not None:
            try:
                self.rfile.close()
            except OSError:
                pass
            self.rfile = None
        if self.sock is not None:
            try:
                self.sock.close()
            except OSError:
                pass
            self.sock = None

    def _ensure_connected(self):
        if self.sock is None:
            sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
            sock.settimeout(self.timeout)
            self.sock = sock
            self.rfile = sock.makefile("rb")

    def call_mcp_rpc(self, raw_json_line):
        payload = encode_resp2_array(["MCP.RPC", raw_json_line])
        last_err = None
        for _ in range(2):
            try:
                self._ensure_connected()
                self.sock.sendall(payload)
                return read_resp_reply(self.rfile)
            except (OSError, EOFError) as exc:
                last_err = exc
                self.close()
        return True, f"Failed to reach Rudis at {self.host}:{self.port}: {last_err}"


def write_stdout_line(text):
    sys.stdout.write(text.rstrip("\r\n") + "\n")
    sys.stdout.flush()


def main():
    parser = argparse.ArgumentParser(
        description="Zero-dependency MCP stdio bridge for Rudis (forwards JSON-RPC 2.0 via MCP.RPC)."
    )
    parser.add_argument(
        "--host",
        default=os.environ.get("RUDIS_HOST", "127.0.0.1"),
        help="Rudis hostname (default: env RUDIS_HOST or 127.0.0.1)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("RUDIS_PORT", "6379")),
        help="Rudis RESP port (default: env RUDIS_PORT or 6379)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=10.0,
        help="Socket timeout in seconds (default: 10.0)",
    )
    args = parser.parse_args()

    client = RudisRpcClient(args.host, args.port, timeout=args.timeout)
    try:
        for raw_line in sys.stdin:
            line = raw_line.strip()
            if not line:
                continue

            try:
                msg = json.loads(line)
            except json.JSONDecodeError as exc:
                err_resp = {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": f"Parse error: {exc}"},
                }
                write_stdout_line(json.dumps(err_resp))
                continue

            # JSON-RPC 2.0 notifications have no `id` field and expect no response.
            has_id = isinstance(msg, dict) and "id" in msg
            if not has_id:
                continue

            req_id = msg.get("id")
            method = msg.get("method", "")
            if method == "notifications/initialized":
                continue

            is_err, reply = client.call_mcp_rpc(line)
            if is_err:
                err_resp = {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32000, "message": reply},
                }
                write_stdout_line(json.dumps(err_resp))
            else:
                write_stdout_line(reply)
    except KeyboardInterrupt:
        pass
    finally:
        client.close()


if __name__ == "__main__":
    main()
