#!/usr/bin/env python3
"""siastats hub — consolidated multi-node dashboard with tabs.

Serves the shared page.html plus an injected tab bar. Node dashboards are
rendered by the SAME client code, pointed at this hub's proxy endpoints
(/n/<id>/api/summary), so the browser only ever needs this one port.
Per-node siastats instances keep running standalone; add a node by adding
one entry to hub-nodes.json.
"""
import json
import os
import threading
import time
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
CONF_PATH = os.environ.get("SIASTATS_HUB_CONF", os.path.join(HERE, "hub-nodes.json"))
PAGE_PATH = os.environ.get("SIASTATS_HUB_PAGE", os.path.join(HERE, "page.html"))
PORT = int(os.environ.get("SIASTATS_HUB_PORT", "8790"))
REFRESH = 5.0
FETCH_TIMEOUT = 10.0

with open(CONF_PATH) as f:
    NODES = json.load(f)
NODE_IDS = {n["id"] for n in NODES}
CACHE = {n["id"]: {"ts": 0.0, "data": None, "ok": False} for n in NODES}


def refresh_loop():
    while True:
        for n in NODES:
            try:
                url = n["url"].rstrip("/") + "/api/summary"
                with urllib.request.urlopen(url, timeout=FETCH_TIMEOUT) as r:
                    CACHE[n["id"]] = {
                        "ts": time.time(),
                        "data": json.loads(r.read().decode()),
                        "ok": True,
                    }
            except Exception as e:
                c = CACHE[n["id"]]
                c["ok"] = False
                if c["data"] is None:
                    c["data"] = {"error": repr(e), "now": ""}
        time.sleep(REFRESH)


HEAD_INJECT = "<script>window.BASE='%s';</script>" % (NODES[0]["id"] and ("/n/" + NODES[0]["id"]))

TAB_CSS = """<style>
.tab{display:inline-block;padding:6px 14px;margin:0 8px 8px 0;border:1px solid var(--border);border-radius:8px;cursor:pointer;font-size:13px;color:var(--dim);user-select:none}
.tab:hover{color:var(--fg)}
.tab.active{background:var(--card);color:var(--acc);border-color:var(--acc)}
.nodecard{background:var(--card);border:1px solid var(--border);border-radius:8px;padding:14px;cursor:pointer}
.nodecard:hover{border-color:var(--acc)}
.nodecard .grid{margin-bottom:0}
</style>"""


def hub_js():
    nodes_json = json.dumps([{"id": n["id"], "label": n.get("label", n["id"])} for n in NODES])
    return """<script>
(function(){
 const HNODES=%(nodes)s;
 let active=null, fleetTimer=null;
 const $$=id=>document.getElementById(id);
 const esc2=s=>{const d=document.createElement('div');d.textContent=s==null?'':String(s);return d.innerHTML};
 function buildTabs(){
  const t=$$('tabs'); t.style.display='block';
  t.innerHTML=[{id:'__fleet__',label:'Fleet overview'}].concat(HNODES).map(n=>
   `<span class="tab" data-id="${n.id}">${esc2(n.label)}</span>`).join('');
  t.querySelectorAll('.tab').forEach(el=>el.onclick=()=>selectTab(el.dataset.id));
 }
 function selectTab(id){
  active=id;
  document.querySelectorAll('.tab').forEach(el=>el.classList.toggle('active',el.dataset.id===id));
  if(id==='__fleet__'){
   $$('main').style.display='none'; $$('fleet').style.display='block';
   document.title='Sia hub';
   clearInterval(fleetTimer); fleetTick(); fleetTimer=setInterval(fleetTick,5000);
  }else{
   clearInterval(fleetTimer);
   $$('fleet').style.display='none'; $$('main').style.display='block';
   window.BASE='/n/'+id;
   const nd=HNODES.find(n=>n.id===id);
   if(nd){$$('node-name').textContent=nd.label; document.title=nd.label+' — Sia hub';}
   if(typeof tick==='function'){tick();}
  }
 }
 async function fleetTick(){
  let f; try{f=await (await fetch('/fleet')).json()}catch(e){return}
  $$('fleet').innerHTML=f.nodes.map(n=>{
   const d=n.summary||{}; const s=d.status||{}; const a=d.api||{};
   const sc=v=>Number(v||0).toLocaleString('en-US',{maximumFractionDigits:1});
   const scU=a.sc_usd||0;
   const curState=()=>{try{return JSON.parse(localStorage.getItem('siacur')||'{}')}catch(e){return{}}};
   const curOf=k=>!!scU&&curState()[k]==='usd';
   const usdF=v=>{const u=(v||0)*scU;const dp=u>=100?0:u>=1?2:4;return '$'+u.toLocaleString('en-US',{minimumFractionDigits:dp,maximumFractionDigits:dp})};
   const curChip=k=>scU?`<span class="curbtn${curOf(k)?' on':''}" onclick="event.stopPropagation();window.__curFlip&&window.__curFlip('${k}')" title="click to show ${curOf(k)?'SC':'USD'}">${curOf(k)?'USD ⇄':'SC ⇄ USD'}</span>`:'';
   const chip=n.ok?(s.backlog_active?`<span class="chip catch">catching up ${Math.min(100,Math.round(100*(s.backlog_done||0)/Math.max(1,s.backlog_total||1)))}%%</span>`:'<span class="chip live">LIVE</span>'):'<span class="chip err">DOWN</span>';
   const sync=a.height?`<span class="chip ${a.synced?'live':'catch'}">${a.synced?'SYNCED':'index lag'}</span>`:'';
   const errs=(d.levels_24h&&d.levels_24h.error)||0;
   const maxfill=(a.volumes||[]).reduce((m,v)=>Math.max(m,v.pct||0),0);
   const vols=(a.volumes||[]);
   const full=vols.filter(v=>(v.pct||0)>90).length;
   return `<div class="nodecard" onclick="window.__selectTab && __selectTab('${n.id}')">
    <h2 style="font-size:15px;color:var(--fg);margin-bottom:8px">${esc2(n.label)} ${chip} ${sync}</h2>
    <div class="grid">
     <div class="card"><div class="k">wallet</div><div class="v">${scU?(curOf('wallet')?usdF((a.wallet_sc||0)+(a.unconfirmed_sc||0)):sc((a.wallet_sc||0)+(a.unconfirmed_sc||0)))+' '+curChip('wallet'):sc((a.wallet_sc||0)+(a.unconfirmed_sc||0))+' <small>SC</small>'}<div style="font-size:10px;color:var(--dim)">${curOf('wallet')?usdF(a.wallet_sc)+' &middot; +'+usdF(a.unconfirmed_sc||0):'spendable '+sc(a.wallet_sc)+' &middot; unconfirmed +'+sc(a.unconfirmed_sc||0)}</div></div></div>
     <div class="card"><div class="k">earned revenue</div><div class="v">${scU?(curOf('earn')?usdF(a.earned&&a.earned.total):sc(a.earned&&a.earned.total))+' '+curChip('earn'):sc(a.earned&&a.earned.total)+' <small>SC</small>'}</div></div>
     <div class="card"><div class="k">ingest rate</div><div class="v">${esc2(s.rate_lps||'0')} <small>lines/s</small></div></div>
     <div class="card"><div class="k">errors 24h</div><div class="v" style="color:${errs?'var(--err)':'inherit'}">${errs}</div></div>
     <div class="card"><div class="k">data stores</div><div class="v">${vols.length} <small>${full} near-full</small></div></div>
     <div class="card"><div class="k">max volume fill</div><div class="v">${maxfill}%%</div></div>
    </div>
    <div style="color:var(--dim);font-size:11px;margin-top:8px">last log line: ${esc2(s.last_line_ts||'-')} · hostd ${esc2(a.version||'?')} · syncer peers ${esc2(a.syncer_peers||'-')} · alerts ${(a.alerts||[]).length}</div>
   </div>`;
  }).join('<div style="height:12px"></div>');
 }
 window.__curFlip=k=>{let st={};try{st=JSON.parse(localStorage.getItem('siacur')||'{}')}catch(e){}
  st[k]=st[k]==='usd'?'sc':'usd';localStorage.setItem('siacur',JSON.stringify(st));fleetTick();};
 window.__selectTab=selectTab;
 buildTabs();
 selectTab('%(default)s');
})();
</script>""" % {"nodes": nodes_json, "default": NODES[0]["id"]}


def build_page():
    with open(PAGE_PATH) as f:
        page = f.read()
    page = page.replace("<title>Sia hostd node</title>",
                        "<title>Sia hub</title>")
    page = page.replace("</head>", TAB_CSS + "\n" + HEAD_INJECT + "\n</head>")
    page = page.replace("</body>", hub_js() + "\n</body>")
    return page


PAGE = build_page()


class Handler(BaseHTTPRequestHandler):
    def _json(self, obj, code=200):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _json(self, obj, code=200):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        path = self.path.split("?")[0]
        suffix = None
        for ep in ("/api/alerts/dismiss", "/api/notable/dismiss", "/api/events/dismiss"):
            if path.startswith("/n/") and path.endswith(ep):
                suffix = ep
        if suffix:
            nid = path[len("/n/"):-len(suffix)]
            node = next((n for n in NODES if n["id"] == nid), None)
            if not node:
                self._json({"error": "unknown node %s" % nid}, 404)
                return
            try:
                length = int(self.headers.get("Content-Length", 0))
                body = self.rfile.read(length) or b"[]"
                json.loads(body)
                req = urllib.request.Request(
                    node["url"].rstrip("/") + suffix,
                    data=body, method="POST")
                req.add_header("Content-Type", "application/json")
                with urllib.request.urlopen(req, timeout=15) as r:
                    r.read()
            except Exception as e:
                self._json({"error": repr(e)}, 502)
                return
            self._json({"ok": True, "node": nid, "path": suffix})
        else:
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()

    def do_GET(self):
        path = self.path.split("?")[0]
        if path == "/" or path == "/index.html":
            body = PAGE.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store, must-revalidate")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif path == "/fleet":
            self._json({
                "ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "nodes": [
                    {"id": n["id"], "label": n.get("label", n["id"]),
                     "ok": CACHE[n["id"]]["ok"],
                     "age_s": round(time.time() - CACHE[n["id"]]["ts"], 1) if CACHE[n["id"]]["ts"] else None,
                     "summary": CACHE[n["id"]]["data"]}
                    for n in NODES],
            })
        elif path.startswith("/n/") and path.endswith("/api/summary"):
            nid = path[len("/n/"):-len("/api/summary")]
            if nid not in NODE_IDS:
                self._json({"error": "unknown node %s" % nid}, 404)
                return
            c = CACHE[nid]
            self._json(c["data"] if c["data"] is not None else {"error": "no data yet"})
        elif path == "/healthz":
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"ok")
        elif path == "/favicon.ico":
            self.send_response(204)
            self.end_headers()
        else:
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()

    def log_message(self, fmt, *args):
        pass


def main():
    threading.Thread(target=refresh_loop, daemon=True).start()
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    print("[siastats-hub] consolidated dashboard on http://0.0.0.0:%d/  nodes=%s"
          % (PORT, ", ".join(n["id"] for n in NODES)), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
