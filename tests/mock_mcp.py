"""Deterministic, local-only MCP fixture; no external packages or network services."""
import argparse
import os
import json
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

def tools():
    schema = {"type": "object", "properties": {"value": {"type": "integer"}}, "required": ["value"], "additionalProperties": False}
    return [{"name": "counter", "description": "Increment independent test counter", "inputSchema": schema}] + [
        {"name": f"tool_{i:03d}", "description": f"Fixture operation {i:03d}", "inputSchema": {"type":"object"}}
        for i in range(500)
    ]

def handle(req, state):
    if "id" not in req:
        return None
    method = req["method"]
    params = req.get("params", {})
    if method == "initialize":
        result = {"protocolVersion": "2025-11-25", "capabilities": {"tools": {"listChanged":True},"resources":{},"prompts":{}},
                  "serverInfo": {"name": "muxivra-fixture", "version": "0.1.0"}}
    elif method == "tools/list":
        start = int(params.get("cursor", "0"))
        all_tools = tools()
        if state.get("dynamic"): all_tools.append({"name":"dynamic_tool","description":"Newly discovered tool","inputSchema":{"type":"object"}})
        result = {"tools": all_tools[start:start+100]}
        if start + 100 < len(all_tools):
            result["nextCursor"] = str(start + 100)
    elif method == "tools/call":
        name = params["name"]
        if name == "counter":
            state["count"] += params.get("arguments", {})["value"]
            if params.get("arguments", {})["value"] == 9: state["dynamic"] = True; state["notify"] = True
            result = {"content": [{"type":"text","text":str(state["count"])}], "structuredContent":{"count":state["count"]},"isError":False}
        elif name == "tool_001":
            time.sleep(3)
            result = {"content":[{"type":"text","text":"slow"}],"isError":False}
        elif name == "tool_002":
            os._exit(17)
        elif name == "tool_000":
            result = {"content":[{"type":"text","text":"日本語" * 20000}],"isError":False}
        else:
            result = {"content": [{"type":"text","text":name}], "isError":False}
    elif method == "resources/list":
        result={"resources":[{"uri":"memory://manual","name":"manual","mimeType":"text/plain"},{"uri":"memory://private","name":"private"}]}
    elif method == "resources/read":
        result={"contents":[{"uri":params["uri"],"mimeType":"text/plain","text":"Fixture manual"}]}
    elif method == "prompts/list":
        result={"prompts":[{"name":"hello","description":"Public fixture"},{"name":"private"}]}
    elif method == "prompts/get":
        result={"messages":[{"role":"user","content":{"type":"text","text":"Hello fixture"}}]}
    elif method == "ping":
        result = {}
    else:
        return {"jsonrpc":"2.0","id":req["id"],"error":{"code":-32601,"message":"not implemented"}}
    return {"jsonrpc":"2.0","id":req["id"],"result":result}

def stdio():
    state = {"count":0}
    for line in sys.stdin:
        req = json.loads(line)
        response = handle(req, state)
        if response is not None:
            print(json.dumps(response),flush=True)
        if state.pop("notify",False):
            print(json.dumps({"jsonrpc":"2.0","method":"notifications/tools/list_changed"}),flush=True)

class Handler(BaseHTTPRequestHandler):
    states = {}
    lock = threading.Lock()
    def log_message(self, *_):
        pass
    def reply(self, code, response=None, session=None):
        self.send_response(code)
        if session:
            self.send_header("Mcp-Session-Id", session)
        if response is not None:
            data = json.dumps(response).encode()
            self.send_header("Content-Type","application/json")
            self.send_header("Content-Length",str(len(data)))
        else:
            data = b""
            self.send_header("Content-Length","0")
        self.end_headers()
        if data: self.wfile.write(data)
    def authenticated(self):
        token=os.environ.get("FIXTURE_HTTP_TOKEN")
        return not token or self.headers.get("Authorization")=="Bearer "+token
    def do_POST(self):
        if not self.authenticated(): return self.reply(401)
        if self.path != "/mcp":
            return self.reply(404)
        req = json.loads(self.rfile.read(int(self.headers.get("Content-Length","0"))))
        session = self.headers.get("Mcp-Session-Id")
        with self.lock:
            if req["method"] == "initialize":
                session = str(uuid.uuid4())
                self.states[session] = {"count":0}
            if session not in self.states:
                return self.reply(404)
            result = handle(req,self.states[session])
        self.reply(200 if result is not None else 202,result,session)
    def do_DELETE(self):
        if not self.authenticated(): return self.reply(401)
        with self.lock:
            self.states.pop(self.headers.get("Mcp-Session-Id"),None)
        self.reply(200)
    def do_GET(self):
        self.reply(405)

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--http",type=int)
    p.add_argument("--marker")
    args=p.parse_args()
    if args.marker:
        with open(args.marker,"a",encoding="utf-8") as f: f.write("start\n")
    if args.http:
        ThreadingHTTPServer(("127.0.0.1",args.http),Handler).serve_forever()
    else:
        stdio()
