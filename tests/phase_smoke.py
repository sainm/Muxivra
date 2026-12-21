"""Local smoke test for trusted, versioned session policy (no real backends)."""
import concurrent.futures
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import tempfile
import time

from smoke import BASE_DIR, DATA_TOKEN, MCP, TOKEN, free_port, request


def run(binary):
    port = free_port()
    base = f"http://127.0.0.1:{port}"
    auth = {"Authorization": "Bearer " + TOKEN}

    def admin(path, method="GET", body=None, expected=200):
        status, result, _ = request(base + "/api/v1" + path, method, body, auth)
        assert status == expected, (path, status, result)
        return result

    def binding(task, phase, allow_counter=False):
        grants = [{"backend": "fixture", "name": "counter",
                   "required_arguments": {"value": 1}},
                  {"backend": "fixture", "name": "tool_001"}] if allow_counter else []
        return {"task_id": task, "phase": phase, "upstreams": ["fixture"] if allow_counter else [],
                "tool_grants": grants}

    def must_deny(client, value):
        args = {"name": "fixture__counter", "arguments": {"value": value}}
        try:
            result = client.tool("call_tool", args)
        except AssertionError as failure:
            payload = failure.args[0]
            assert isinstance(payload, dict) and payload.get("error", {}).get("code") == -32602, failure
            return
        assert result.get("isError") is True, result

    def counter(client):
        return client.tool("call_tool", {"name": "fixture__counter", "arguments": {"value": 1}})[
            "structuredContent"]["count"]

    with tempfile.TemporaryDirectory() as tmp:
        config = Path(tmp) / "gateway.yaml"
        marker = Path(tmp) / "fixture-starts.txt"
        config.write_text(json.dumps({
            "gateway": {"listen": f"127.0.0.1:{port}", "health_interval_secs": 0,
                        "default_session_deny": True, "data_token_env": "MUXIVRA_DATA_TOKEN"},
            "servers": [{"name": "fixture", "allowed_tools": ["counter", "tool_001"],
                         "connection": {"transport": "stdio", "command": sys.executable,
                                        "args": [str(BASE_DIR / "mock_mcp.py"), "--marker", str(marker)]}}],
        }), encoding="utf-8")
        env = dict(os.environ, MUXIVRA_ADMIN_TOKEN=TOKEN, MUXIVRA_DATA_TOKEN=DATA_TOKEN,
                   RUST_LOG="muxivra::gateway=debug")
        missing_admin = dict(env)
        missing_admin.pop("MUXIVRA_ADMIN_TOKEN", None)
        startup = subprocess.run([binary, "--config", str(config)], env=missing_admin,
                                 capture_output=True, text=True, timeout=5)
        assert startup.returncode != 0 and "strict phase mode requires" in startup.stderr, startup.stderr
        proc = subprocess.Popen([binary, "--config", str(config)], env=env,
                                stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace")
        counter_admitted = threading.Event()
        lines = []
        def drain():
            for line in proc.stderr:
                lines.append(line)
                if "waiting for backend dispatch" in line and "fixture__counter" in line:
                    counter_admitted.set()
        reader = threading.Thread(target=drain, daemon=True)
        reader.start()
        peers = []
        try:
            for _ in range(100):
                assert proc.poll() is None, "Muxivra exited during startup"
                try:
                    if request(base + "/healthz")[0] == 200:
                        break
                except OSError:
                    pass
                time.sleep(.05)
            else:
                raise AssertionError("Muxivra did not start")
            a, b = MCP(base + "/mcp"), MCP(base + "/mcp")
            peers.extend([a, b])
            sid = a.tool("search_tools", {"query": "counter"})["structuredContent"]["gateway_session_id"]
            entries = admin("/sessions")["sessions"]
            assert len(entries) == 2 and all(x["strict"] and x["policy_version"] == 0 for x in entries), entries
            must_deny(a, 1)
            assert not marker.exists(), "unassigned strict task launched a backend"
            endpoint = f"/sessions/{sid}/policy"
            admin(endpoint, "PUT", {"binding": binding("case-a", "execute", True)}, 428)
            first = admin(endpoint, "PUT", {"expected_version": 0, "binding": binding("case-a", "execute", True)})
            assert first["policy_version"] == 1, first
            must_deny(b, 1)
            must_deny(a, 2)
            assert counter(a) == 1, "unassigned call changed the counter"
            admin(endpoint, "PUT", {"expected_version": 1, "binding": binding("case-b", "execute", True)}, 409)
            # Keep the counter grant in the next phase. Rejection now proves the
            # request is fenced by its old version, not merely by removal of the tool.
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                slow = pool.submit(a.tool, "call_tool", {"name": "fixture__tool_001", "arguments": {}})
                deadline = time.monotonic() + 7
                while "slow-active" not in marker.read_text(encoding="utf-8"):
                    assert time.monotonic() < deadline, "slow fixture did not enter its upstream"
                    time.sleep(.025)
                counter_admitted.clear()
                queued = pool.submit(must_deny, a, 1)
                assert counter_admitted.wait(2), "counter was not queued at its backend gate"
                second = admin(endpoint, "PUT", {"expected_version": 1, "binding": binding("case-a", "verify", True)})
                assert second["policy_version"] == 2, second
                assert not slow.done(), "slow test fixture ended before the phase transition"
                response = slow.result(timeout=10)
                assert response.get("isError") is True, response
                assert "result withheld" in response["content"][0]["text"], response
                assert "do not retry automatically" in response["content"][0]["text"], response
                queued.result(timeout=10)
            assert counter(a) == 2, "old phase request reached the backend"
            third = admin(endpoint, "PUT", {"expected_version": 2, "binding": binding("case-a", "review")})
            assert third["policy_version"] == 3, third
            admin(endpoint, "PUT", {"expected_version": 1, "binding": binding("case-a", "execute", True)}, 409)
            must_deny(a, 1)
            print("PASS: default deny, scoped grants, stale phase queue, session isolation and version conflicts")
        except Exception:
            print("".join(lines[-30:]), file=sys.stderr)
            raise
        finally:
            for peer in peers:
                try:
                    peer.close()
                except (AssertionError, OSError):
                    pass
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
            reader.join(timeout=5)
            proc.stderr.close()


if __name__ == "__main__":
    run(str(Path(sys.argv[1]).resolve()))
