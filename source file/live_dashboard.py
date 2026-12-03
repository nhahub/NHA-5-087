"""Live market dashboard on top of the financialdw views.
Setup (once):   pip install flask mysql-connector-python
Run:            python live_dashboard.py
Open:           http://localhost:5000   (refreshes every 10 seconds)
"""
import json, os, getpass
from decimal import Decimal
from flask import Flask, Response
import mysql.connector

import webbrowser, threading

# ====== EDIT ONLY THESE FOUR LINES ======
DB_HOST = "localhost"
DB_PORT = 3306
DB_USER = "root"
DB_PASSWORD = "0000"   # <-- اكتبي باسورد MySQL هنا بين العلامتين
# ========================================

CFG = dict(host=DB_HOST, port=DB_PORT, user=DB_USER, password=DB_PASSWORD, database="financialdw")

app = Flask(__name__)
QUERIES = {
    "day": "SELECT * FROM vw_stream_latest_day_move",
    "latest": "SELECT * FROM vw_stream_latest_price",
    "summary": "SELECT * FROM vw_stream_summary",
    "status": "SELECT * FROM vw_stream_status",
    "latency": "SELECT * FROM vw_stream_latency",
    "hist": "SELECT * FROM vw_hist_risk_return",
    "history": "SELECT AssetName, event_time_utc, change_since_first_pct FROM vw_stream_price_history ORDER BY event_time_utc",
}

def conv(o):
    return float(o) if isinstance(o, Decimal) else str(o)

@app.route("/api/data")
def data():
    con = mysql.connector.connect(**CFG)
    cur = con.cursor(dictionary=True)
    out = {}
    for k, q in QUERIES.items():
        cur.execute(q)
        out[k] = cur.fetchall()
    con.close()
    return Response(json.dumps(out, default=conv), mimetype="application/json")

@app.route("/")
def index():
    return Response(PAGE, mimetype="text/html")

PAGE = r"""<!DOCTYPE html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Live Market Dashboard</title><style>
:root{--bg:#03060d;--card:#08111f;--tx:#e6efff;--mu:#7f93b5;--bd:#12305c;--up:#2ed18a;--dn:#ff5a6e;--ac:#2f7bff}
.card{box-shadow:0 4px 18px #0a2a6633}h1{color:#4d94ff}
*{box-sizing:border-box}body{margin:0;padding:16px;background:var(--bg);color:var(--tx);font-family:system-ui,"Segoe UI",sans-serif}
h1{font-size:20px;margin:0}h2{font-size:13px;margin:0 0 10px;color:var(--mu);text-transform:uppercase;letter-spacing:.04em}
.top{display:flex;justify-content:space-between;flex-wrap:wrap;gap:8px;margin-bottom:14px;align-items:center}
.chip{background:var(--card);border:1px solid var(--bd);border-radius:20px;padding:4px 12px;font-size:12px;color:var(--mu)}
.grid{display:grid;gap:12px;margin-bottom:12px}.tick{grid-template-columns:repeat(auto-fill,minmax(150px,1fr))}.two{grid-template-columns:repeat(auto-fit,minmax(320px,1fr))}
.card{background:var(--card);border:1px solid var(--bd);border-radius:12px;padding:14px;min-width:0;overflow-x:auto}
.n{font-size:12px;color:var(--mu)}.p{font-size:20px;font-weight:700;margin:2px 0}.c{font-size:13px;font-weight:600}.s{font-size:10px;color:var(--mu)}
.up{color:var(--up)}.dn{color:var(--dn)}.flash{animation:fl 1.2s}@keyframes fl{from{background:#2f6fed55}to{background:var(--card)}}
.row{display:grid;grid-template-columns:100px 1fr 62px;gap:8px;align-items:center;font-size:12px;margin:5px 0}
.bw{position:relative;height:14px;background:var(--bg);border-radius:4px}.bw i{position:absolute;top:0;height:100%;border-radius:3px}.bw b{position:absolute;left:50%;top:-2px;width:1px;height:18px;background:var(--mu)}
table{width:100%;border-collapse:collapse;font-size:12px}th,td{padding:6px 8px;text-align:right;border-bottom:1px solid var(--bd);white-space:nowrap}th:first-child,td:first-child{text-align:left}th{color:var(--mu)}
select{background:var(--bg);color:var(--tx);border:1px solid var(--bd);border-radius:6px;padding:3px}
</style></head><body>
<div class="top"><h1>Live Market Dashboard</h1><div><span class="chip" id="st">connecting...</span> <span class="chip" id="up">-</span></div></div>
<div class="grid tick" id="tick"></div>
<div class="grid two"><div class="card"><h2>Total change since first streamed event</h2><div id="tot"></div></div>
<div class="card"><h2>Today's move</h2><div id="day"></div></div></div>
<div class="grid two"><div class="card"><h2>Price change since first event <select id="sel"></select></h2><svg id="ln" viewBox="0 0 420 220" width="100%"></svg></div>
<div class="card"><h2>Historical risk &amp; return</h2><table id="hist"></table></div></div>
<div class="card"><h2>Pipeline latency</h2><table id="lt"></table></div>
<script>
var D=null,prev={};
function f(v,d){return Number(v).toLocaleString("en-US",{minimumFractionDigits:d,maximumFractionDigits:d})}
function pc(v){return(v>0?"+":"")+f(v,2)+"%"}function cl(v){return v>0?"up":v<0?"dn":""}function ar(v){return v>0?"▲":v<0?"▼":"■"}
function $(i){return document.getElementById(i)}
function bars(id,rows,key){var m=Math.max.apply(null,rows.map(function(r){return Math.abs(r[key])}))||1;
rows=rows.slice().sort(function(a,b){return b[key]-a[key]});
$(id).innerHTML=rows.map(function(r){var v=r[key],w=Math.abs(v)/m*50;return '<div class="row"><span>'+r.AssetName+'</span><div class="bw"><b></b><i style="background:var('+(v>=0?"--up":"--dn")+');width:'+w+'%;left:'+(v>=0?50:50-w)+'%"></i></div><span class="'+cl(v)+'" style="text-align:right">'+pc(v)+'</span></div>'}).join("")}
function line(){var a=$("sel").value,pts=D.history.filter(function(r){return r.AssetName==a}).map(function(r){return[Date.parse(r.event_time_utc.replace(" ","T")+"Z"),r.change_since_first_pct]});
if(!pts.length){$("ln").innerHTML="";return}var x0=pts[0][0],x1=pts[pts.length-1][0]||x0+1,ys=pts.map(function(p){return p[1]}),lo=Math.min(0,Math.min.apply(null,ys)),hi=Math.max(0,Math.max.apply(null,ys)),rg=(hi-lo)||1;
var X=function(t){return 40+(t-x0)/((x1-x0)||1)*370},Y=function(v){return 200-(v-lo)/rg*185};
var d=pts.map(function(p,i){return(i?"L":"M")+X(p[0]).toFixed(1)+","+Y(p[1]).toFixed(1)}).join("");
$("ln").innerHTML='<line x1="40" x2="410" y1="'+Y(0)+'" y2="'+Y(0)+'" stroke="var(--mu)" stroke-dasharray="3"/><path d="'+d+'" fill="none" stroke="var(--ac)" stroke-width="2"/><text x="2" y="14" font-size="10" fill="var(--mu)">'+f(hi,2)+'%</text><text x="2" y="205" font-size="10" fill="var(--mu)">'+f(lo,2)+'%</text>'}
function draw(){
var st=D.status[0]||{};$("st").textContent=st.total_events+" events · "+st.minutes_since_last_load+" min since last load";$("up").textContent="updated "+new Date().toLocaleTimeString();
var lp={};D.latest.forEach(function(r){lp[r.AssetName]=r});
$("tick").innerHTML=D.day.map(function(r){var l=lp[r.AssetName]||{},ch=prev[r.AssetName]!==undefined&&prev[r.AssetName]!=r.last_price;
return '<div class="card'+(ch?" flash":"")+'"><div class="n">'+r.AssetName+'</div><div class="p">'+f(r.last_price,r.last_price>1000?0:2)+'</div><div class="c '+cl(r.change_pct)+'">'+ar(r.change_pct)+" "+pc(r.change_pct)+'</div><div class="s">'+(l.last_event_time||"").slice(0,19)+' UTC</div></div>'}).join("");
D.day.forEach(function(r){prev[r.AssetName]=r.last_price});
bars("tot",D.summary,"total_change_pct");bars("day",D.day,"change_pct");
if(!$("sel").options.length){$("sel").innerHTML=D.summary.map(function(r){return"<option>"+r.AssetName+"</option>"}).join("");$("sel").onchange=line}
line();
$("hist").innerHTML="<tr><th>Asset</th><th>CAGR %</th><th>Vol %</th><th>Max DD %</th><th>Ret/Risk</th></tr>"+D.hist.map(function(r){return"<tr><td>"+r.AssetName+"</td><td class='"+cl(r.cagr_pct)+"'>"+f(r.cagr_pct,2)+"</td><td>"+f(r.annual_volatility_pct,2)+"</td><td class='dn'>"+f(r.max_drawdown_pct,2)+"</td><td>"+f(r.return_per_risk,2)+"</td></tr>"}).join("");
$("lt").innerHTML="<tr><th>Hour</th><th>Events</th><th>Avg sec</th><th>Max sec</th></tr>"+D.latency.map(function(r){return"<tr><td>"+r.event_hour+"</td><td>"+r.events+"</td><td class='"+(r.avg_seconds_to_warehouse>100?"dn":"up")+"'>"+f(r.avg_seconds_to_warehouse,1)+"</td><td>"+r.max_seconds_to_warehouse+"</td></tr>"}).join("")}
function load(){fetch("/api/data").then(function(r){return r.json()}).then(function(j){D=j;draw()}).catch(function(e){$("st").textContent="connection error"})}
load();setInterval(load,10000);
</script></body></html>"""

if __name__ == "__main__":
    threading.Timer(1.5, lambda: webbrowser.open("http://localhost:5000")).start()
    app.run(port=5000)
