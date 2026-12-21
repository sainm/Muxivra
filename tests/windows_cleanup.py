"""Verify Windows session and process shutdown with an actual stdio process tree."""

import contextlib
import ctypes
from ctypes import wintypes
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from mock_mcp import stdio
from smoke import DATA_TOKEN, TOKEN, MCP, free_port, request


def run_backend(marker: Path) -> None:
    # The grandchild does not watch stdin. Merely closing the immediate MCP
    # child's pipes therefore cannot make this test pass.
    leaf = subprocess.Popen(
        [sys.executable, str(Path(__file__).resolve()), "--leaf"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
    )
    marker.write_text(json.dumps([os.getpid(), leaf.pid]), encoding="utf-8")
    stdio(None)


@contextlib.contextmanager
def watch_processes(pids):
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
    kernel32.OpenProcess.restype = wintypes.HANDLE
    kernel32.WaitForSingleObject.argtypes = (wintypes.HANDLE, wintypes.DWORD)
    kernel32.WaitForSingleObject.restype = wintypes.DWORD
    kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
    kernel32.CloseHandle.restype = wintypes.BOOL
    handles = {}
    try:
        for pid in pids:
            handle = kernel32.OpenProcess(0x00100000, False, pid)  # SYNCHRONIZE
            if not handle:
                raise ctypes.WinError(ctypes.get_last_error())
            handles[pid] = handle
            assert kernel32.WaitForSingleObject(handle, 0) == 258, f"fixture PID {pid} was not alive"
        yield lambda pid: kernel32.WaitForSingleObject(handles[pid], 10_000) == 0
    finally:
        for handle in handles.values():
            kernel32.CloseHandle(handle)


def stop(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.terminate()
    proc.wait(timeout=10)


def run(binary: Path, action: str) -> None:
    with tempfile.TemporaryDirectory() as work:
        root = Path(work)
        logfile = root / "gateway.log"
        marker = root / "pids.json"
        conf = root / "gateway.json"
        port = free_port()
        base = f"http://127.0.0.1:{port}"
        conf.write_text(json.dumps({
            "gateway": {"listen": f"127.0.0.1:{port}", "health_interval_secs": 0},
            "servers": [{
                "name": "fixture", "allowed_tools": ["counter"],
                "connection": {"transport": "stdio", "command": sys.executable,
                               "args": [str(Path(__file__).resolve()), "--backend", str(marker)]},
            }],
        }), encoding="utf-8")
        env = dict(os.environ, MUXIVRA_ADMIN_TOKEN=TOKEN, MUXIVRA_DATA_TOKEN=DATA_TOKEN)
        with logfile.open("wb") as log:
            proc = subprocess.Popen([str(binary), "--config", str(conf)], env=env,
                                    stdout=log, stderr=log)
            try:
                for _ in range(100):
                    assert proc.poll() is None, "gateway exited while starting"
                    try:
                        if request(base + "/healthz")[0] == 200:
                            break
                    except OSError:
                        pass
                    time.sleep(0.05)
                else:
                    raise AssertionError("gateway did not start")
                mcp = MCP(base + "/mcp")
                result = mcp.tool("call_tool", {"name": "fixture__counter", "arguments": {"value": 1}})
                assert result["structuredContent"]["count"] == 1, result
                pids = json.loads(marker.read_text(encoding="utf-8"))
                with watch_processes(pids) as exited:
                    if action == "session":
                        mcp.close()
                    else:
                        stop(proc)
                    for pid in pids:
                        assert exited(pid), f"{action}: fixture process {pid} was not shut down"
                    if action == "session":
                        assert proc.poll() is None, "session close shut down the gateway"
            finally:
                stop(proc)
        # A leaked inherited Windows handle would prevent deletion.
        logfile.unlink()
        print(f"PASS: Windows {action} shutdown released fixture tree and gateway log")


if __name__ == "__main__":
    if sys.argv[1] == "--leaf":
        time.sleep(60)  # limit the lifetime even if the assertion fails
    elif sys.argv[1] == "--backend":
        run_backend(Path(sys.argv[2]))
    else:
        if sys.platform != "win32":
            raise SystemExit("Windows cleanup acceptance must run on Windows")
        for action in ("session", "gateway"):
            run(Path(sys.argv[1]).resolve(), action)
