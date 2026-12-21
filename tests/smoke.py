"""End-to-end stdio+HTTP, management health/config, sessions, tool budget."""
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import secrets

BASE_DIR=Path(__file__).resolve().parent
TOKEN=secrets.token_hex(32)

def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0))
        return sock.getsockname()[1]

def request(url, method="GET", data=None, headers=None):
    h=dict(headers or {})
    body=None
    if data is not None:
        h["Content-Type"]="application/json"
        body=json.dumps(data).encode()
    req=urllib.request.Request(url, data=body, headers=h, method=method)
    try:
        response=urllib.request.urlopen(req,timeout=60)
    except urllib.error.HTTPError as error:
        response=error
    with response:
        if "text/event-stream" in response.headers.get("Content-Type",""):
            event=[]
            result=None
            while True:
                line=response.readline().decode()
                if line=="":
                    break
                if line.startswith("data:"):
                    event.append(line[5:].strip())
                elif not line.strip() and event:
                    candidate=json.loads("\n".join(event))
                    event=[]
                    if "id" in candidate:
                        result=candidate
                        break
        else:
            raw=response.read()
            try:
                result=json.loads(raw) if raw else None
            except json.JSONDecodeError:
                result=raw.decode(errors="replace")
        return response.status,result,response.headers

class MCP:
    def __init__(self,url):
        self.url=url
        self.session=None
        self.id=0
        result=self.call("initialize",{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"smoke","version":"1"}})
        assert result["protocolVersion"]=="2025-11-25",result
        assert self.session,"expected stateful session"
        self.call("notifications/initialized",notification=True)
    def call(self,method,params=None,notification=False,error=False):
        self.id+=1
        data={"jsonrpc":"2.0","method":method}
        if params is not None: data["params"]=params
        if not notification: data["id"]=self.id
        headers={"Accept":"application/json, text/event-stream","MCP-Protocol-Version":"2025-11-25"}
        if self.session: headers["Mcp-Session-Id"]=self.session
        status,result,response_headers=request(self.url,"POST",data,headers)
        self.session=response_headers.get("Mcp-Session-Id",self.session)
        assert status in (200,202),(status,result)
        if notification: return
        if error:
            assert "error" in result,result
            return result["error"]
        assert result and "result" in result,result
        return result["result"]
    def tool(self,name,args=None,error=False):
        return self.call("tools/call",{"name":name,"arguments":args or {}},error=error)

def run(binary):
    port, remote_port=free_port(),free_port()
    base=f"http://127.0.0.1:{port}"
    fixture=[sys.executable,str(BASE_DIR/"mock_mcp.py")]
    remote=subprocess.Popen(fixture+["--http",str(remote_port)])
    proc=None
    try:
        for _ in range(100):
            try:
                with socket.create_connection(("127.0.0.1",remote_port),timeout=.2):
                    break
            except OSError: time.sleep(.05)
        with tempfile.TemporaryDirectory() as work:
            path=Path(work)/"gateway.yaml"
            path.write_text(json.dumps({
                "gateway":{"listen":f"127.0.0.1:{port}","connect_timeout_secs":10},
                "servers":[
                    {"name":"fixture","allow_all_tools":True,"connection":{"transport":"stdio","command":fixture[0],"args":fixture[1:]}},
                    {"name":"remote","allowed_tools":["counter"],"connection":{"transport":"http","url":f"http://127.0.0.1:{remote_port}/mcp"}}
                ]
            }),encoding="utf-8")
            env=dict(os.environ,MUXIVRA_ADMIN_TOKEN=TOKEN)
            logfile=Path(work)/"gateway.log"
            with logfile.open("w+") as log:
                proc=subprocess.Popen([binary,"--config",str(path)],env=env,stdout=log,stderr=log)
                try:
                    for _ in range(100):
                        if proc.poll() is not None: raise RuntimeError("gateway exited")
                        try:
                            if request(base+"/healthz")[0]==200: break
                        except OSError: pass
                        time.sleep(.1)
                    auth={"Authorization":"Bearer "+TOKEN}
                    def admin(path,method="GET",data=None,revision=None,expected=200):
                        h=dict(auth)
                        if revision: h["If-Match"]='"'+revision+'"'
                        code,result,_=request(base+"/api/v1"+path,method,data,h)
                        assert code==expected,(path,code,result)
                        return result
                    assert request(base+"/api/v1/config")[0]==401
                    assert request(base+"/api/v1/config",headers=dict(auth,Origin="http://evil.example"))[0]==403
                    before=admin("/servers")
                    assert {s["status"] for s in before["servers"]}=={"unchecked"}
                    checked=admin("/servers/fixture/check","POST")["server"]
                    assert (checked["status"],checked["total_tools"],checked["permitted_tools"])==("available",501,501),checked
                    http_checked=admin("/servers/remote/check","POST")["server"]
                    assert (http_checked["status"],http_checked["total_tools"],http_checked["permitted_tools"])==("available",501,1),http_checked
                    a=MCP(base+"/mcp"); b=MCP(base+"/mcp")
                    assert {t["name"] for t in a.call("tools/list")["tools"]}=={"search_tools","get_tool","call_tool"}
                    found=a.tool("search_tools",{"query":"fixture__tool_451","limit":1})
                    assert found["structuredContent"]["tools"][0]["name"]=="fixture__tool_451",found
                    schema=a.tool("get_tool",{"name":"fixture__counter"})
                    assert schema["structuredContent"]["inputSchema"]["required"]==["value"]
                    def counter(client,server,value):
                        return client.tool("call_tool",{"name":server+"__counter","arguments":{"value":value}})["structuredContent"]["count"]
                    assert counter(a,"fixture",1)==1
                    assert counter(a,"fixture",2)==3
                    assert counter(b,"fixture",1)==1
                    assert counter(a,"remote",4)==4
                    assert counter(b,"remote",1)==1
                    bad=a.tool("call_tool",{"name":"fixture__counter","arguments":{"value":"oops"}})
                    assert bad.get("isError") is True,bad
                    a.tool("get_tool",{"name":"remote__tool_001"},error=True)
                    a.tool("fixture__counter",{"value":1},error=True)
                    rev=admin("/config")["revision"]
                    new=admin("/exposure","PUT",{"mode":"hybrid","max_visible_tools":4,"pinned_tools":["fixture__counter"]},rev)
                    admin("/exposure","PUT",{"mode":"search","max_visible_tools":32,"pinned_tools":[]},rev,409)
                    hybrid=MCP(base+"/mcp")
                    assert len(hybrid.call("tools/list")["tools"])==4
                    assert hybrid.tool("fixture__counter",{"value":1})["structuredContent"]["count"]==1
                    update=admin("/servers/fixture","PUT",{"name":"fixture","enabled":False,"allowed_tools":[],"connection":{"transport":"stdio","command":fixture[0],"args":fixture[1:]}},new["revision"])
                    assert admin("/servers/fixture")["server"]["status"]=="disabled"
                    a.tool("call_tool",{"name":"fixture__counter","arguments":{"value":1}},error=True)
                    newer=MCP(base+"/mcp")
                    assert len(newer.call("tools/list")["tools"])==3
                    admin("/servers/remote","DELETE",revision=update["revision"])
                    assert len(admin("/servers")["servers"])==1
                    print("PASS: management auth/config, health, 501 tools, stdio/HTTP, independent sessions, schema/policy, hybrid and revocation")
                finally:
                    proc.terminate()
                    try: proc.wait(timeout=10)
                    except subprocess.TimeoutExpired: proc.kill(); proc.wait()
                    log.seek(0)
                    print(log.read()[-12000:])
    finally:
        remote.terminate()
        try: remote.wait(timeout=10)
        except subprocess.TimeoutExpired: remote.kill(); remote.wait()

if __name__=="__main__":
    run(str(Path(sys.argv[1]).resolve()))
