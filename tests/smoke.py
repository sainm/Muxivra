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
import concurrent.futures

BASE_DIR=Path(__file__).resolve().parent
TOKEN=secrets.token_hex(32)
DATA_TOKEN=secrets.token_hex(32)
UPSTREAM_TOKEN=secrets.token_hex(32)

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
                    payload="\n".join(event)
                    event=[]
                    if not payload.strip(): continue
                    candidate=json.loads(payload)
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
        headers={"Accept":"application/json, text/event-stream","MCP-Protocol-Version":"2025-11-25","Authorization":"Bearer "+DATA_TOKEN}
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
    def close(self):
        if self.session is not None:
            headers={"Accept":"application/json, text/event-stream","MCP-Protocol-Version":"2025-11-25","Authorization":"Bearer "+DATA_TOKEN,"Mcp-Session-Id":self.session}
            status,_,_=request(self.url,"DELETE",headers=headers)
            assert status in (200,202,204),status
            self.session=None

def run(binary):
    port, remote_port=free_port(),free_port()
    base=f"http://127.0.0.1:{port}"
    fixture=[sys.executable,str(BASE_DIR/"mock_mcp.py")]
    remote=subprocess.Popen(fixture+["--http",str(remote_port)],env=dict(os.environ,FIXTURE_HTTP_TOKEN=UPSTREAM_TOKEN))
    proc=None
    try:
        for _ in range(100):
            try:
                with socket.create_connection(("127.0.0.1",remote_port),timeout=.2):
                    break
            except OSError: time.sleep(.05)
        with tempfile.TemporaryDirectory() as work:
            path=Path(work)/"gateway.yaml"
            marker=Path(work)/"starts.txt"
            path.write_text(json.dumps({
                "gateway":{"listen":f"127.0.0.1:{port}","connect_timeout_secs":10,"health_interval_secs":0,"catalog_refresh_secs":3,"data_token_env":"MUXIVRA_DATA_TOKEN"},
                "servers":[
                    {"name":"fixture","allow_all_tools":True,"allowed_resources":["memory://manual"],"allowed_prompts":["hello"],"connection":{"transport":"stdio","command":fixture[0],"args":fixture[1:]+["--marker",str(marker)]}},
                    {"name":"remote","allowed_tools":["counter"],"connection":{"transport":"http","url":f"http://127.0.0.1:{remote_port}/mcp","bearer_token_env":"FIXTURE_HTTP_TOKEN"}}
                ]
            }),encoding="utf-8")
            env=dict(os.environ,MUXIVRA_ADMIN_TOKEN=TOKEN,MUXIVRA_DATA_TOKEN=DATA_TOKEN,FIXTURE_HTTP_TOKEN=UPSTREAM_TOKEN)
            logfile=Path(work)/"gateway.log"
            clients=[]
            def new_client():
                c=MCP(base+"/mcp")
                clients.append(c)
                return c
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
                    assert request(base+"/mcp","POST",{"jsonrpc":"2.0","id":1,"method":"ping"}, {"Accept":"application/json, text/event-stream"})[0]==401
                    assert request(base+"/api/v1/config",headers=dict(auth,Origin="http://evil.example"))[0]==403
                    before=admin("/servers")
                    assert {s["status"] for s in before["servers"]}=={"unchecked"}
                    checked=admin("/servers/fixture/check","POST")["server"]
                    assert (checked["status"],checked["total_tools"],checked["permitted_tools"])==("available",501,501),checked
                    http_checked=admin("/servers/remote/check","POST")["server"]
                    assert (http_checked["status"],http_checked["total_tools"],http_checked["permitted_tools"])==("available",501,1),http_checked
                    inventory=admin("/servers/fixture/tools?offset=100&limit=20")["inventory"]
                    assert inventory["total"]==501 and len(inventory["tools"])==20 and inventory["next_offset"]==120,inventory
                    assert admin("/servers/check-all","POST")["servers"][0]["status"]=="available"
                    imported=admin("/import/preview","POST",{"format":"vscode","content":json.dumps({"servers":{"sample":{"type":"stdio","command":"example"}}})})
                    assert imported["servers"][0]["enabled"] is False
                    assert admin("/config/export/vscode")["servers"]["muxivra"]["url"]==base+"/mcp"
                    a=new_client(); b=new_client()
                    starts=marker.read_text().count("start")
                    assert len(a.call("tools/list")["tools"]) == 3
                    assert a.tool("search_tools",{"query":"fixture__counter"})["structuredContent"]["tools"][0]["name"]=="fixture__counter"
                    assert marker.read_text().count("start")==starts, "warm catalog launched a stdio process"
                    resources=a.call("resources/list")["resources"]
                    assert len(resources)==1 and resources[0]["uri"].startswith("muxivra://resource/")
                    uri=resources[0]["uri"]
                    assert a.call("resources/read",{"uri":uri})["contents"][0]["uri"]==uri
                    a.call("resources/read",{"uri":"memory://private"},error=True)
                    assert [p["name"] for p in a.call("prompts/list")["prompts"]]==["fixture__hello"]
                    assert a.call("prompts/get",{"name":"fixture__hello"})["messages"][0]["content"]["text"]=="Hello fixture"
                    a.call("prompts/get",{"name":"fixture__private"},error=True)
                    assert {t["name"] for t in a.call("tools/list")["tools"]}=={"search_tools","get_tool","call_tool"}
                    found=a.tool("search_tools",{"query":"fixture__tool_451","limit":1})
                    assert found["structuredContent"]["tools"][0]["name"]=="fixture__tool_451",found
                    schema=a.tool("get_tool",{"name":"fixture__counter"})
                    assert schema["structuredContent"]["inputSchema"]["required"]==["value"]
                    def counter(client,server,value):
                        return client.tool("call_tool",{"name":server+"__counter","arguments":{"value":value}})["structuredContent"]["count"]
                    retained=a.tool("call_tool",{"name":"fixture__tool_000","arguments":{}})["structuredContent"]
                    result_id=retained["result_id"]
                    paged_error=a.tool("call_tool",{"name":"fixture__tool_004","arguments":{}})
                    assert paged_error.get("isError") is True,paged_error
                    error_page=a.tool("get_tool",{"result_id":paged_error["structuredContent"]["result_id"]})
                    assert error_page["structuredContent"]["json_chunk"],error_page
                    offset=0
                    chunks=[]
                    while offset is not None:
                        page=a.tool("get_tool",{"result_id":result_id,"offset":offset})["structuredContent"]
                        chunks.append(page["json_chunk"])
                        offset=page["next_offset"]
                    assert json.loads("".join(chunks))["content"][0]["text"]=="日本語"*20000
                    b.tool("get_tool",{"result_id":result_id},error=True)
                    assert counter(a,"fixture",1)==1
                    assert counter(a,"fixture",2)==3
                    assert counter(b,"fixture",1)==1
                    assert counter(a,"remote",4)==4
                    assert counter(b,"remote",1)==1
                    expired_stateful=new_client()
                    assert counter(expired_stateful,"remote",1)==1
                    expired=expired_stateful.tool("call_tool",{"name":"remote__counter","arguments":{"value":90}})
                    assert expired.get("isError") is True and "not replayed" in expired["content"][0]["text"],expired
                    assert expired["structuredContent"]["failure_kind"]=="upstream_session_expired",expired
                    still_expired=expired_stateful.tool("call_tool",{"name":"remote__counter","arguments":{"value":1}})
                    assert still_expired.get("isError") is True,still_expired
                    # Slow fixture must not hold the entire downstream session lock.
                    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                        slow=pool.submit(a.tool,"call_tool",{"name":"fixture__tool_001","arguments":{}})
                        time.sleep(.3)
                        assert counter(a,"remote",0)==4
                        assert not slow.done(), "independent backend call was serialized behind slow fixture"
                        assert slow.result(timeout=10)["content"][0]["text"]=="slow"
                    assert counter(b,"fixture",9)==10
                    # A known alias and an old schema must refresh without a preceding search.
                    for _ in range(10):
                        known=b.tool("get_tool",{"name":"fixture__tool_003"})
                        if known["structuredContent"]["inputSchema"].get("required")==["label"]: break
                        time.sleep(.1)
                    else: raise AssertionError("known tool retained its old schema")
                    invalid=b.tool("call_tool",{"name":"fixture__tool_003","arguments":{}})
                    assert invalid.get("isError") is True,invalid
                    assert b.tool("call_tool",{"name":"fixture__tool_003","arguments":{"label":"fixture"}})["content"][0]["text"]=="tool_003"
                    # Upstream list_changed notification marks the catalog dirty immediately.
                    for _ in range(10):
                        time.sleep(.15)
                        found=b.tool("search_tools",{"query":"fixture__dynamic_tool","limit":1})
                        if found["structuredContent"]["tools"] and found["structuredContent"]["tools"][0]["name"]=="fixture__dynamic_tool": break
                    else: raise AssertionError("upstream tool change was not discovered")
                    bad=a.tool("call_tool",{"name":"fixture__counter","arguments":{"value":"oops"}})
                    assert bad.get("isError") is True,bad
                    a.tool("get_tool",{"name":"remote__tool_001"},error=True)
                    a.tool("fixture__counter",{"value":1},error=True)
                    # Per-session stage restriction must not leak to another session.
                    sid=a.tool("search_tools",{"query":"counter"})["structuredContent"]["gateway_session_id"]
                    bid=b.tool("search_tools",{"query":"counter"})["structuredContent"]["gateway_session_id"]
                    assert sid != bid
                    admin(f"/sessions/{sid}/policy","PUT",{"tools":["fixture__counter"]})
                    a.tool("get_tool",{"name":"remote__counter"},error=True)
                    a.tool("get_tool",{"result_id":result_id},error=True)
                    assert counter(a,"fixture",1)==4
                    assert counter(b,"remote",1)==2
                    # Global policy update retains the allowed stateful connection.
                    rev=admin("/config")["revision"]
                    changed=admin("/policy","PUT",{"exposure":{"mode":"search","max_visible_tools":32,"pinned_tools":[]},"server_tools":{"fixture":["counter"]}},rev)
                    assert counter(a,"fixture",1)==5
                    a.tool("get_tool",{"name":"fixture__tool_451"},error=True)
                    rev=changed["revision"]
                    admin("/servers/fixture/lifecycle/restart","POST",revision=rev)
                    a.tool("get_tool",{"name":"fixture__counter"},error=True)
                    restarted=new_client()
                    assert counter(restarted,"fixture",1)==1
                    stop=admin("/servers/fixture/lifecycle/stop","POST",revision=rev)
                    assert admin("/servers/fixture")["server"]["status"]=="disabled"
                    restarted.tool("get_tool",{"name":"fixture__counter"},error=True)
                    start=admin("/servers/fixture/lifecycle/start","POST",revision=stop["revision"])
                    assert admin("/servers/fixture/check","POST")["server"]["status"]=="available"
                    rev=start["revision"]
                    assert len(admin("/events")["events"])>0
                    new=admin("/exposure","PUT",{"mode":"hybrid","max_visible_tools":4,"pinned_tools":["fixture__counter"]},rev)
                    admin("/exposure","PUT",{"mode":"search","max_visible_tools":32,"pinned_tools":[]},rev,409)
                    hybrid=new_client()
                    assert len(hybrid.call("tools/list")["tools"])==4
                    assert hybrid.tool("fixture__counter",{"value":1})["structuredContent"]["count"]==1
                    update=admin("/servers/fixture","PUT",{"name":"fixture","enabled":False,"allowed_tools":[],"connection":{"transport":"stdio","command":fixture[0],"args":fixture[1:]}},new["revision"])
                    assert admin("/servers/fixture")["server"]["status"]=="disabled"
                    a.tool("call_tool",{"name":"fixture__counter","arguments":{"value":1}},error=True)
                    newer=new_client()
                    assert len(newer.call("tools/list")["tools"])==3
                    deleted=admin("/servers/remote","DELETE",revision=update["revision"])
                    assert len(admin("/servers")["servers"])==1
                    applied=admin("/import/apply","POST",{"servers":imported["servers"]},deleted["revision"])
                    assert admin("/servers/sample")["server"]["status"]=="disabled"
                    admin("/import/apply","POST",{"servers":imported["servers"]},applied["revision"],400)
                    policy=admin("/policy","PUT",{"exposure":{"mode":"search","max_visible_tools":3,"pinned_tools":[]},"server_tools":{"fixture":[],"sample":[]}},applied["revision"])
                    assert admin("/config")["revision"]==policy["revision"]
                    admin("/import/apply","POST",{"servers":[{"name":"check-all","enabled":False,"connection":{"transport":"stdio","command":"never-run"}}]},policy["revision"],400)
                    failserver={"name":"broken","enabled":True,"connection":{"transport":"stdio","command":"muxivra-does-not-exist-xyz"}}
                    failed=admin("/servers/broken","PUT",failserver,policy["revision"])
                    assert admin("/servers/broken/check","POST")["server"]["status"]=="unavailable"
                    fixed={"name":"broken","enabled":True,"reconnect_stateless":True,"allowed_tools":["counter","tool_002"],"connection":{"transport":"stdio","command":fixture[0],"args":fixture[1:]}}
                    admin("/servers/broken","PUT",fixed,failed["revision"])
                    assert admin("/servers/broken/check","POST")["server"]["status"]=="available"
                    empty_marker=Path(work)/"empty-starts.txt"
                    empty=admin("/servers/empty","PUT",{"name":"empty","connection":{"transport":"stdio","command":fixture[0],"args":fixture[1:]+["--marker",str(empty_marker)]}},admin("/config")["revision"])
                    fresh=new_client()
                    fresh.call("tools/list")
                    fresh.tool("search_tools",{"query":"counter"})
                    assert not empty_marker.exists(), "denied backend was launched"
                    assert counter(fresh,"broken",3)==3
                    lost=fresh.tool("call_tool",{"name":"broken__tool_002","arguments":{}})
                    assert lost.get("isError") is True,lost
                    immediate=fresh.tool("call_tool",{"name":"broken__counter","arguments":{"value":1}})
                    assert immediate.get("isError") is True,immediate
                    time.sleep(2.5)
                    assert counter(fresh,"broken",1)==1, "stateless reconnect must use a new upstream session"
                    stateless_http={"name":"remote-stateless","allowed_tools":["counter","tool_005"],
                                    "allowed_resources":["memory://rejected"],"allowed_prompts":["reject"],
                                    "reconnect_stateless":True,"connection":{"transport":"http","url":f"http://127.0.0.1:{remote_port}/mcp","bearer_token_env":"FIXTURE_HTTP_TOKEN"}}
                    admin("/servers/remote-stateless","PUT",stateless_http,admin("/config")["revision"])
                    http_recovery=new_client()
                    assert counter(http_recovery,"remote-stateless",3)==3
                    rejected=http_recovery.tool("call_tool",{"name":"remote-stateless__tool_005","arguments":{}})
                    assert rejected.get("isError") and "JSON-RPC error" in rejected["content"][0]["text"],rejected
                    assert rejected["structuredContent"]["failure_kind"]=="upstream_rejected",rejected
                    assert "fixture private diagnostic" not in json.dumps(rejected),rejected
                    (resource,) = http_recovery.call("resources/list")["resources"]
                    rejected=http_recovery.call("resources/read",{"uri":resource["uri"]},error=True)
                    assert rejected["data"]["failure_kind"]=="upstream_rejected",rejected
                    assert "JSON-RPC error" in json.dumps(rejected) and "fixture private diagnostic" not in json.dumps(rejected),rejected
                    rejected=http_recovery.call("prompts/get",{"name":"remote-stateless__reject"},error=True)
                    assert rejected["data"]["failure_kind"]=="upstream_rejected",rejected
                    assert "JSON-RPC error" in json.dumps(rejected) and "fixture private diagnostic" not in json.dumps(rejected),rejected
                    assert counter(http_recovery,"remote-stateless",0)==3, "application errors discarded a healthy session"
                    expired=http_recovery.tool("call_tool",{"name":"remote-stateless__counter","arguments":{"value":91}})
                    assert expired.get("isError") is True,expired
                    time.sleep(2.5)
                    assert counter(http_recovery,"remote-stateless",1)==1
                    assert counter(http_recovery,"remote-stateless",92)==93
                    time.sleep(3.1)
                    stale=http_recovery.tool("get_tool",{"name":"remote-stateless__counter"})
                    assert stale.get("isError") is True,stale
                    query={"query":"counter","server":"remote-stateless"}
                    recovering=http_recovery.tool("search_tools",query)["structuredContent"]
                    assert recovering["tools"] == [], "catalog exposed stale schema during recovery backoff"
                    time.sleep(2.5)
                    recovered=http_recovery.tool("search_tools",query)["structuredContent"]
                    assert [tool["name"] for tool in recovered["tools"]]==["remote-stateless__counter"],recovered
                    assert counter(http_recovery,"remote-stateless",1)==1, "catalog expiry did not recover on later call"
                    for client in reversed(clients):
                        client.close()
                    print("PASS: management, health, catalogs/schema, paging/errors, lifecycle, stateless recovery without replay, stdio/HTTP, sessions and revocation")
                finally:
                    for client in reversed(clients):
                        try: client.close()
                        except Exception: pass  # Do not mask a failed assertion on the way out.
                    proc.terminate()
                    try: proc.wait(timeout=10)
                    except subprocess.TimeoutExpired: proc.kill(); proc.wait()
                    log.seek(0)
                    print(log.read()[-12000:])
    finally:
        remote.terminate()
        try: remote.wait(timeout=10)
        except subprocess.TimeoutExpired: remote.kill(); remote.wait()

def run_stdio(binary):
    with tempfile.TemporaryDirectory() as work:
        path=Path(work)/"gateway.yaml"
        path.write_text(json.dumps({
            "gateway":{"transport":"stdio","listen":f"127.0.0.1:{free_port()}","health_interval_secs":5,"probe_stdio":True},
            "servers":[{"name":"fixture","allowed_tools":["counter"],"connection":{"transport":"stdio","command":sys.executable,"args":[str(BASE_DIR/"mock_mcp.py")]}}]
        }),encoding="utf-8")
        port=json.loads(path.read_text())["gateway"]["listen"]
        with (Path(work)/"stderr.log").open("w+") as log:
            proc=subprocess.Popen([binary,"--config",str(path)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log,
                text=True,encoding="utf-8",env=dict(os.environ,MUXIVRA_ADMIN_TOKEN=TOKEN))
            try:
                def call(method,params=None,ident=1):
                    msg={"jsonrpc":"2.0","method":method}
                    if params is not None: msg["params"]=params
                    if ident is not None: msg["id"]=ident
                    proc.stdin.write(json.dumps(msg)+"\n"); proc.stdin.flush()
                    if ident is None: return None
                    while True:
                        line=proc.stdout.readline()
                        assert line,"stdio gateway closed"
                        response=json.loads(line)
                        if response.get("id")==ident: return response["result"]
                call("initialize",{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"smoke","version":"1"}})
                call("notifications/initialized",ident=None)
                assert len(call("tools/list")["tools"])==3
                result=call("tools/call",{"name":"call_tool","arguments":{"name":"fixture__counter","arguments":{"value":7}}})
                assert result["structuredContent"]["count"]==7
                for _ in range(25):
                    status=request("http://"+port+"/api/v1/servers",headers={"Authorization":"Bearer "+TOKEN})[1]["servers"][0]
                    if status["source"]=="probe" and status["status"]=="available": break
                    time.sleep(.5)
                else: raise AssertionError("scheduled health probe did not complete")
                print("PASS: native stdio frontend and background stdio probe")
            finally:
                if proc.stdin: proc.stdin.close()
                try: proc.wait(timeout=5)
                except subprocess.TimeoutExpired: proc.kill();proc.wait()
                log.seek(0);print(log.read()[-4000:])

if __name__=="__main__":
    run(str(Path(sys.argv[1]).resolve()))
    run_stdio(str(Path(sys.argv[1]).resolve()))
