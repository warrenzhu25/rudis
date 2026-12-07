"""Shared hard watchdog timeout helper for Rudis benchmark scripts.

Detects hangs cleanly: on timeout, dumps all Python thread tracebacks to stderr,
terminates any registered child server/client processes, and exits with code 124.
"""

import faulthandler
import os
import sys
import threading

_PROCS = []


def register_proc(proc):
    """Track a subprocess.Popen so the watchdog can kill it on timeout."""
    if proc is not None:
        _PROCS.append(proc)
    return proc


def install_watchdog(timeout_s: int, name: str = "benchmark"):
    """Install a daemon watchdog timer that aborts with exit code 124 on hang."""
    if timeout_s <= 0:
        return None
    faulthandler.enable(all_threads=True)

    def _on_timeout():
        sys.stderr.write(
            f"\n[FATAL] {name} hung > {timeout_s}s; dumping all thread tracebacks:\n"
        )
        faulthandler.dump_traceback(file=sys.stderr, all_threads=True)
        sys.stderr.flush()
        for p in list(_PROCS):
            try:
                if p.poll() is None:
                    p.kill()
            except Exception:
                pass
        os._exit(124)

    timer = threading.Timer(timeout_s, _on_timeout)
    timer.daemon = True
    timer.start()
    return timer
