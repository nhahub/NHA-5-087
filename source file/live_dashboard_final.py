
"""Market Command Center - dashboard on top of all financialdw views.
Setup (once):   pip install flask mysql-connector-python
Run:            python live_dashboard_pro.py
Open:           http://localhost:5000
Charts use Apache ECharts from a CDN, so the browser needs internet access.
"""
import json, threading, time, webbrowser
from decimal import Decimal

from flask import Flask, Response
import mysql.connector

# ====== EDIT ONLY THESE FOUR LINES ======
DB_HOST = "localhost"
DB_PORT = 3306
DB_USER = "root"
DB_PASSWORD = "0000"
# ========================================

CFG = dict(host=DB_HOST, port=DB_PORT, user=DB_USER, password=DB_PASSWORD, database="financialdw")
LIVE_REFRESH_SEC = 10
HIST_CACHE_SEC = 3600   # historical views are heavy (correlation takes ~5s), so cache them

LIVE = {
    "latest": "SELECT * FROM vw_stream_latest_price",
    "day": "SELECT * FROM vw_stream_latest_day_move",
    "summary": "SELECT * FROM vw_stream_summary",
    "status": "SELECT * FROM vw_stream_status",
    "latency": "SELECT * FROM vw_stream_latency",
    "activity": "SELECT * FROM vw_stream_activity",
    "history": "SELECT AssetName, event_time_utc, Price, change_since_first_pct "
               "FROM vw_stream_price_history ORDER BY event_time_utc DESC LIMIT 5000",
}
HIST = {
    "risk": "SELECT * FROM vw_hist_risk_return",
    "last": "SELECT * FROM vw_hist_latest",
    "types": "SELECT * FROM vw_hist_asset_type_summary",
    "corr": "SELECT * FROM vw_hist_correlation",
    "coverage": "SELECT * FROM vw_hist_coverage",
    "crisis": "SELECT * FROM vw_hist_crisis_returns",
    "dow": "SELECT * FROM vw_hist_day_of_week",
    "month": "SELECT * FROM vw_hist_month_seasonality",
    "yearly": "SELECT * FROM vw_hist_yearly_return",
    "growth": "SELECT AssetName, FullDate, growth_of_100 FROM vw_hist_growth_of_100 ORDER BY AssetName, FullDate",
    "drawdown": "SELECT AssetName, FullDate, drawdown_pct FROM vw_hist_drawdown ORDER BY AssetName, FullDate",
}

app = Flask(__name__)
_cache = {"time": 0, "body": None}
_lock = threading.Lock()


def conv(o):
    return float(o) if isinstance(o, Decimal) else str(o)


def run_queries(queries):
    """Run each query on its own, so one broken view does not blank the whole page."""
    out, errors = {}, {}
    con = mysql.connector.connect(**CFG)
    try:
        cur = con.cursor(dictionary=True)
        for key, sql in queries.items():
            try:
                cur.execute(sql)
                out[key] = cur.fetchall()
            except mysql.connector.Error as e:
                out[key], errors[key] = [], str(e)
        cur.close()
    finally:
        con.close()
    out["errors"] = errors
    return out


def monthly(rows, field, pick):
    """Shrink daily series to one point per month: {asset: [[date, value], ...]}."""
    buckets = {}
    for r in rows:
        if r[field] is None:
            continue
        date, value = str(r["FullDate"])[:10], float(r[field])
        months = buckets.setdefault(r["AssetName"], {})
        old = months.get(date[:7])
        months[date[:7]] = (date, value) if old is None else pick(old, (date, value))
    return {asset: [list(v) for _, v in sorted(m.items())] for asset, m in buckets.items()}


def reply(payload, status=200):
    body = payload if isinstance(payload, str) else json.dumps(payload, default=conv)
    return Response(body, status=status, mimetype="application/json")


@app.route("/api/live")
def live():
    try:
        out = run_queries(LIVE)
    except mysql.connector.Error as e:
        return reply({"fatal": str(e)}, 500)
    out["history"].reverse()
    return reply(out)


@app.route("/api/hist")
def hist():
    with _lock:
        if _cache["body"] and time.time() - _cache["time"] < HIST_CACHE_SEC:
            return reply(_cache["body"])
        try:
            out = run_queries(HIST)
        except mysql.connector.Error as e:
            return reply({"fatal": str(e)}, 500)
        # growth: last value of each month. drawdown: worst value of each month (keeps the real lows)
        out["growth"] = monthly(out["growth"], "growth_of_100", lambda old, new: new)
        out["drawdown"] = monthly(out["drawdown"], "drawdown_pct", lambda old, new: min(old, new, key=lambda x: x[1]))
        body = json.dumps(out, default=conv)
        if not out["errors"]:
            _cache.update(time=time.time(), body=body)
        return reply(body)


@app.route("/")
def index():
    return Response(PAGE.replace("__REFRESH__", str(LIVE_REFRESH_SEC)), mimetype="text/html")


PAGE = r"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Market Command Center</title>
<script src="https://cdn.jsdelivr.net/npm/echarts@5.5.0/dist/echarts.min.js"></script>
<style>
:root{--bg:#050914;--card:#0b1324cc;--tx:#e8f0ff;--mu:#8296bb;--bd:#1b2d52;--up:#22d39a;--dn:#ff5673;--ac:#4d8dff}
*{box-sizing:border-box}body{margin:0;padding:18px;color:var(--tx);font-family:system-ui,"Segoe UI",sans-serif;min-height:100vh;
background:radial-gradient(1000px 500px at 10% -10%,#14306b66,transparent),radial-gradient(800px 500px at 100% 0,#4a1d7a44,transparent),var(--bg)}
header{display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:10px}
h1{margin:0;font-size:22px;background:linear-gradient(90deg,#7fb2ff,#c08bff);-webkit-background-clip:text;background-clip:text;color:transparent}
h2{margin:0 0 8px;font-size:12px;color:var(--mu);text-transform:uppercase;letter-spacing:.07em}
.chip{display:inline-block;padding:5px 12px;border:1px solid var(--bd);border-radius:20px;font-size:12px;color:var(--mu);background:var(--card)}
.chip.ok{color:var(--up);border-color:var(--up)}.chip.bad{color:var(--dn);border-color:var(--dn)}
nav{display:flex;gap:6px;margin:16px 0;flex-wrap:wrap}
button{background:var(--card);color:var(--mu);border:1px solid var(--bd);border-radius:9px;padding:8px 18px;cursor:pointer;font-size:13px}
button.on{background:linear-gradient(90deg,#2563eb,#7c3aed);color:#fff;border-color:transparent}
select{background:#0b1324;color:var(--tx);border:1px solid var(--bd);border-radius:6px;padding:3px 8px;margin-left:8px}
.page{display:none}.page.on{display:block}
.grid{display:grid;gap:12px;margin-bottom:12px;grid-template-columns:repeat(auto-fit,minmax(430px,1fr))}
.cards{grid-template-columns:repeat(auto-fill,minmax(175px,1fr))}
.card{background:var(--card);border:1px solid var(--bd);border-radius:14px;padding:14px;min-width:0;overflow-x:auto;box-shadow:0 8px 30px #0006}
.wide{margin-bottom:12px}.ch{height:340px}.tall{height:440px}
.tk{cursor:pointer;transition:.2s}.tk:hover{transform:translateY(-3px);border-color:var(--ac)}.tk.sel{border-color:var(--ac);box-shadow:0 0 18px #4d8dff55}
.n{font-size:12px;color:var(--mu)}.p{font-size:21px;font-weight:700;margin:3px 0}.s{font-size:10px;color:var(--mu)}
.up{color:var(--up)}.dn{color:var(--dn)}.flash{animation:fl 1.4s}@keyframes fl{from{background:#4d8dff66}}
table{width:100%;border-collapse:collapse;font-size:12px}th,td{padding:7px 9px;text-align:right;border-bottom:1px solid var(--bd);white-space:nowrap}
th:first-child,td:first-child{text-align:left}th{color:var(--mu);cursor:pointer}
#err{display:none;margin-top:10px;padding:10px 14px;border:1px solid var(--dn);border-radius:10px;color:var(--dn);font-size:12px}
@media(max-width:520px){.grid{grid-template-columns:1fr}.cards{grid-template-columns:1fr 1fr}}
#bg{position:fixed;inset:0;z-index:-1;pointer-events:none}
body{background-attachment:fixed}
h1{background-size:200% 100%;background-image:linear-gradient(90deg,#7fb2ff,#c08bff,#36cfe0,#7fb2ff);animation:shine 6s linear infinite}
@keyframes shine{to{background-position:200% 0}}
.tape{position:relative;height:54px;margin-top:14px;border-radius:12px;color:#fff;font-size:20px;font-weight:600;
background:linear-gradient(90deg,#1d4ed8,#7c3aed,#db2777,#7c3aed,#1d4ed8);background-size:300% 100%;animation:shine 12s linear infinite;box-shadow:0 0 24px #7c3aed66}
.tape span{position:absolute;inset:0;display:flex;align-items:center;justify-content:center;text-align:center;padding:0 12px;opacity:0;animation:say 15s infinite}
.tape span:nth-child(2){animation-delay:5s}.tape span:nth-child(3){animation-delay:10s}
@keyframes say{0%{opacity:0;transform:translateY(12px)}4%,29%{opacity:1;transform:none}33%,100%{opacity:0;transform:translateY(-12px)}}
@media(max-width:520px){.tape{font-size:15px}}
@media(prefers-reduced-motion:reduce){.tape span:first-child{opacity:1}}
.guide{direction:rtl;text-align:right;line-height:1.9;font-size:14px}.guide h2{font-size:17px;text-transform:none;letter-spacing:0}
.guide h3{font-size:14px;margin:12px 0 2px;color:#fff}.guide p{margin:4px 0;color:#c3d2ee}.guide ul,.guide ol{margin:4px 0;padding-right:20px;color:#c3d2ee}.guide b{color:#fff}
.card{backdrop-filter:blur(8px);transition:border-color .25s,box-shadow .25s}.card:hover{border-color:#35569a}
.page.on .card{animation:rise .55s ease both}.page.on .card:nth-child(2){animation-delay:.09s}.page.on .card:nth-child(3){animation-delay:.18s}
@keyframes rise{from{opacity:0;transform:translateY(16px)}}
.page.on .tk.flashUp{animation:fu 1.6s}.page.on .tk.flashDn{animation:fd 1.6s}
@keyframes fu{20%{background:#22d39a55;transform:scale(1.05)}}@keyframes fd{20%{background:#ff567355;transform:scale(1.05)}}
#ticks .card,#kpi .card{animation:none}#ticks.intro .card,#kpi.intro .card{animation:rise .55s ease both}
.chip.ok{animation:pulse 1.6s infinite}@keyframes pulse{50%{box-shadow:0 0 14px #22d39a99}}
#toasts{position:fixed;right:16px;bottom:16px;display:flex;flex-direction:column;gap:8px;z-index:9}
.toast{background:#0b1324;border:1px solid var(--ac);border-radius:10px;padding:10px 14px;font-size:13px;box-shadow:0 8px 30px #000a;animation:slide .4s ease}
@keyframes slide{from{opacity:0;transform:translateX(60px)}}
.tools{margin-left:auto;display:flex;gap:6px}h2 button{padding:3px 12px;margin-left:8px;font-size:11px}
@media(prefers-reduced-motion:reduce){*{animation:none!important}}
.card{border-top:2px solid var(--hue,#4d8dff)}
.card:nth-child(5n+2){--hue:#c08bff}.card:nth-child(5n+3){--hue:#ff6fb5}.card:nth-child(5n+4){--hue:#ffc247}.card:nth-child(5n){--hue:#2ee6d6}
section>.card:nth-of-type(2){--hue:#ff6fb5}section>.card:nth-of-type(3){--hue:#ffc247}
h2{color:var(--hue,#8fb4ff)}
em{font-style:normal;font-size:10px;padding:1px 7px;border-radius:10px;background:#ffc24722;color:#ffd77a;margin-left:3px;white-space:nowrap}
.langs{display:flex;justify-content:center;gap:8px;margin-bottom:12px}
.guide[dir=ltr]{direction:ltr;text-align:left}.guide[dir=ltr] ul,.guide[dir=ltr] ol{padding-right:0;padding-left:20px}
</style></head><body>
<canvas id="bg"></canvas><div id="toasts"></div>
<header><h1>Market Command Center</h1><div><span class="chip" id="state">connecting...</span> <span class="chip" id="events">-</span> <span class="chip" id="clock">-</span></div></header>
<div class="tape" dir="rtl"><span>استثمارك يبدأ بالفهم، قبل الفلوس</span><span>كل رقم هنا بيحكي حكاية.. اقراها قبل ما تقرر</span><span>اعرف المخاطرة، واختار بثقة</span></div>
<div id="err"></div>
<nav><button class="on" data-p="live">Live</button><button data-p="perf">Performance</button><button data-p="risk">Risk</button><button data-p="season">Seasonality</button><button data-p="health">Pipeline Health</button><button data-p="guide">📘 Guideline</button><span class="tools"><button id="tour">▶ Auto tour</button><button id="full">⛶ Full screen</button></span></nav>

<section class="page on" id="live">
 <div class="grid cards" id="ticks"></div>
 <div class="grid"><div class="card"><h2>Streamed price <select id="sel"></select></h2><div class="ch" id="cLine"></div></div>
 <div class="card"><h2>Latest day move</h2><div class="ch" id="cDay"></div></div></div>
 <div class="card wide"><h2>How wild was each asset? (click a header to sort)</h2><table id="tSum"></table></div>
</section>

<section class="page" id="perf">
 <div class="card wide"><h2>Growth race: value of 100 over time <button id="play">⏸ Pause</button><button id="again">↺ Restart</button></h2><div class="ch tall" id="cRace"></div></div>
 <div class="card wide"><h2>Drawdown from peak (worst per month)</h2><div class="ch tall" id="cDD"></div></div>
 <div class="card wide"><h2>Yearly returns %</h2><div class="ch tall" id="cYear"></div></div>
 <div class="card wide"><h2>Latest historical snapshot</h2><table id="tLast"></table></div>
</section>

<section class="page" id="risk">
 <div class="grid"><div class="card"><h2>Risk vs return (hover for details)</h2><div class="ch tall" id="cScatter"></div></div>
 <div class="card"><h2>Correlation of daily returns</h2><div class="ch tall" id="cCorr"></div></div></div>
 <div class="card wide"><h2>Returns during crises %</h2><div class="ch tall" id="cCrisis"></div></div>
 <div class="card wide"><h2>By asset type</h2><table id="tTypes"></table></div>
</section>

<section class="page" id="season">
 <div class="card wide"><h2>Average daily return % by month</h2><div class="ch tall" id="cMonth"></div></div>
 <div class="card wide"><h2>Average daily return % by weekday</h2><div class="ch tall" id="cDow"></div></div>
</section>

<section class="page" id="health">
 <div class="card wide"><h2>Seconds to warehouse (log scale)</h2><div class="ch" id="cLat"></div></div>
 <div class="card wide"><h2>Stream activity</h2><table id="tAct"></table></div>
 <div class="card wide"><h2>Historical data coverage</h2><table id="tCov"></table></div>
</section>

<section class="page" id="guide">
<div class="langs"><button class="on" data-l="ar">العربية</button><button data-l="en">English</button></div>
<div id="g-ar" class="lang guide" dir="rtl">
 <div class="card wide"><h2>👋 ابدأ من هنا</h2>
  <p>الداشبورد دي <b>بتساعدك تفهم وتقارن</b> بين 10 أصول: أسهم، وعملة رقمية، ودهب، وبترول، ومؤشر، وسعر الدولار قدام الجنيه. هي <b>مش بتتوقع المستقبل ومش بتقولك اشتري إيه</b>، والقرار قرارك.</p></div>
 <div class="grid">
  <div class="card"><h2>📚 كلمات لازم تعرفها</h2>
   <h3>السهم (Stock)</h3><p>حتة صغيرة من ملكية شركة، زي Apple.</p>
   <h3>المؤشر (Index)</h3><p>متوسط لمجموعة شركات. S&amp;P 500 بيمثل حوالي 500 شركة أمريكية كبيرة.</p>
   <h3>السلع والعملات</h3><p>الدهب والبترول سلع. Bitcoin عملة رقمية. USD/EGP معناه الدولار بكام جنيه.</p>
   <h3>الأخضر والأحمر</h3><p>الأخضر يعني السعر طلع، والأحمر يعني نزل.</p></div>
  <div class="card"><h2>⚖️ أهم 4 أرقام</h2>
   <h3>CAGR (متوسط النمو السنوي)</h3><p>الأصل كبر كام في السنة في المتوسط. مثال: 10% يعني 100 جنيه بقت 110 بعد سنة، و121 بعد سنتين.</p>
   <h3>Volatility (التذبذب)</h3><p>السعر بيتهز قد إيه. كل ما الرقم يعلى، الطلوع والنزول يبقى أعنف.</p>
   <h3>Max drawdown (أكبر وقعة)</h3><p>أسوأ نزول من قمة لقاع. <span dir="ltr">-50%</span> يعني الـ 100 بقت 50، وعشان ترجع محتاجة تزيد 100%.</p>
   <h3>Return / Risk (العائد مقابل المخاطرة)</h3><p>النمو مقسوم على التذبذب. الأعلى معناه عائد أكتر مقابل كل وحدة تذبذب.</p></div>
 </div>
 <div class="grid">
  <div class="card"><h2>⚡ صفحة Live</h2><ul>
   <li><b>كروت الأسعار:</b> آخر سعر، والتغير من أول ما بدأنا نستقبل البيانات. 🏆 الأحسن، 🔻 الأسوأ، ⚡ الأكثر تذبذبًا في الفترة دي.</li>
   <li><b>Streamed price:</b> حركة سعر الأصل اللي تختاره.</li>
   <li><b>Latest day move:</b> التغير في آخر يوم فيه بيانات.</li>
   <li><b>How wild was each asset:</b> مدى السعر، ومتوسط الهزة، وأكبر طلعة ونزلة بين تحديثين.</li>
   <li><b>STALE فوق:</b> البيانات قديمة ومش لحظية دلوقتي.</li></ul>
   <p>⚠️ دي فترة قصيرة جدًا، <b>ماتاخدش منها قرار استثمار</b>.</p></div>
  <div class="card"><h2>📈 صفحة Performance</h2><ul>
   <li><b>Growth race:</b> لو حطيت 100 في أول تاريخ متاح للأصل، بقت كام. الأصول بتبدأ في تواريخ مختلفة، فخد بالك وإنت بتقارن.</li>
   <li><b>Drawdown:</b> الأصل كان تحت أعلى قمة وصلها بكام في كل وقت.</li>
   <li><b>Yearly returns:</b> مكسب أو خسارة كل سنة لوحدها.</li>
   <li><b>Latest snapshot:</b> آخر سعر تاريخي، وبعيد عن القمة بكام، والعائد في آخر فترة قصيرة.</li></ul></div>
  <div class="card"><h2>🛡️ صفحة Risk</h2><ul>
   <li><b>Risk vs return:</b> كل ما النقطة أعلى، النمو أكبر. وكل ما تروح يمين، التذبذب أكبر.</li>
   <li><b>Correlation:</b> قريب من 1 يعني الأصلين بيتحركوا مع بعض. قريب من 0 يعني مفيش علاقة واضحة، وده بيفيد في التنويع.</li>
   <li><b>Crises:</b> كل أصل عمل إيه وقت أزمة 2008 وكورونا وسنة 2022.</li>
   <li><b>By asset type:</b> متوسط كل نوع. بعض الأنواع فيها أصل واحد بس.</li></ul></div>
  <div class="card"><h2>🗓️ Seasonality و Pipeline Health</h2><ul>
   <li><b>Seasonality:</b> متوسط العائد اليومي حسب الشهر ويوم الأسبوع. دي ملاحظة من الماضي، مش قاعدة تعتمد عليها.</li>
   <li><b>Pipeline Health:</b> صفحة تقنية بتوضح البيانات بتوصل بسرعة قد إيه ومغطية فترة قد إيه.</li></ul></div>
 </div>
 <div class="card wide"><h2>🧭 إزاي تفكر قبل ما تختار</h2><ol>
   <li><b>هتسيب الفلوس قد إيه؟</b> لو محتاجها قريب، التذبذب العالي خطر عليك.</li>
   <li><b>تستحمل تخسر قد إيه؟</b> بص على Max drawdown واسأل نفسك: لو ده حصل لفلوسي، هعمل إيه؟</li>
   <li><b>العائد يستاهل المخاطرة؟</b> قارن Return / Risk، مش العائد لوحده.</li>
   <li><b>منوّع ولا حاطط كله في حتة؟</b> استخدم Correlation عشان تشوف الأصول اللي مش بتتحرك مع بعض.</li>
   <li><b>عمل إيه في الأزمات؟</b> راجع رسمة Crises.</li></ol>
   <p>⚠️ <b>تنبيه:</b> المحتوى للتعليم والمقارنة ومش نصيحة استثمارية. أداء الماضي مايضمنش المستقبل، ولو القرار كبير استشير متخصص مرخّص.</p></div>
</div>
<div id="g-en" class="lang guide" dir="ltr" hidden>
 <div class="card wide"><h2>👋 Start here</h2>
  <p>This dashboard <b>helps you understand and compare</b> 10 assets: stocks, a cryptocurrency, gold, oil, an index, and the US dollar against the Egyptian pound. It <b>does not predict the future or tell you what to buy</b>. The decision is yours.</p></div>
 <div class="grid">
  <div class="card"><h2>📚 Words to know</h2>
   <h3>Stock</h3><p>A small share of ownership in a company, such as Apple.</p>
   <h3>Index</h3><p>An average of a group of companies. The S&amp;P 500 tracks about 500 large US companies.</p>
   <h3>Commodities and currencies</h3><p>Gold and oil are commodities. Bitcoin is a cryptocurrency. USD/EGP is the price of one US dollar in Egyptian pounds.</p>
   <h3>Green and red</h3><p>Green means the price went up, red means it went down.</p></div>
  <div class="card"><h2>⚖️ The 4 key numbers</h2>
   <h3>CAGR (average yearly growth)</h3><p>How much the asset grew per year on average. At 10%, 100 becomes 110 after one year and 121 after two.</p>
   <h3>Volatility</h3><p>How much the price swings. A higher number means sharper rises and falls.</p>
   <h3>Max drawdown (worst fall)</h3><p>The biggest drop from a peak to a low. -50% means 100 became 50, and it needs a 100% rise to recover.</p>
   <h3>Return / Risk</h3><p>Growth divided by volatility. Higher means more return for each unit of volatility.</p></div>
 </div>
 <div class="grid">
  <div class="card"><h2>⚡ Live page</h2><ul>
   <li><b>Price cards:</b> latest price and change since streaming started. 🏆 best, 🔻 worst, ⚡ most volatile in this period.</li>
   <li><b>Streamed price:</b> price movement of the asset you choose.</li>
   <li><b>Latest day move:</b> change on the most recent day with data.</li>
   <li><b>How wild was each asset:</b> price range, typical swing, and the biggest rise and fall between two updates.</li>
   <li><b>STALE at the top:</b> the data is old, not live right now.</li></ul>
   <p>⚠️ This is a very short period. <b>Do not base an investment decision on it.</b></p></div>
  <div class="card"><h2>📈 Performance page</h2><ul>
   <li><b>Growth race:</b> what 100 became, starting at each asset's first available date. Start dates differ, so compare with care.</li>
   <li><b>Drawdown:</b> how far below its highest peak the asset was over time.</li>
   <li><b>Yearly returns:</b> gain or loss in each year.</li>
   <li><b>Latest snapshot:</b> last historical price, distance from the peak, and the recent short-term return.</li></ul></div>
  <div class="card"><h2>🛡️ Risk page</h2><ul>
   <li><b>Risk vs return:</b> higher dots grew more. Dots further right swing more.</li>
   <li><b>Correlation:</b> close to 1 means two assets move together. Close to 0 means no clear link, which helps diversification.</li>
   <li><b>Crises:</b> how each asset did in the 2008 crisis, the COVID-19 crash and 2022.</li>
   <li><b>By asset type:</b> the average of each type. Some types have only one asset.</li></ul></div>
  <div class="card"><h2>🗓️ Seasonality and Pipeline Health</h2><ul>
   <li><b>Seasonality:</b> average daily return by month and weekday. An observation about the past, not a rule to rely on.</li>
   <li><b>Pipeline Health:</b> a technical page showing how fast data arrives and what period it covers.</li></ul></div>
 </div>
 <div class="card wide"><h2>🧭 Think before you choose</h2><ol>
   <li><b>How long can you leave the money invested?</b> If you need it soon, high volatility is a danger.</li>
   <li><b>How big a loss can you accept?</b> Look at Max drawdown and ask what you would do if it happened to your money.</li>
   <li><b>Is the return worth the risk?</b> Compare Return / Risk, not return alone.</li>
   <li><b>Are you diversified?</b> Use Correlation to find assets that do not move together.</li>
   <li><b>How did it behave in crises?</b> Check the Crises chart.</li></ol>
   <p>⚠️ <b>Note:</b> this is for learning and comparison, not investment advice. Past performance does not guarantee future results. For a big decision, talk to a licensed adviser.</p></div>
</div>
</section>

<script>
var L=null,H=null,sel=null,prev={},charts={},sorts={},errs={live:{},hist:{}};
var UP="#22d39a",DN="#ff5673",AC="#4d8dff",MU="#8296bb",GR="#1b2d52";
var COL=["#4d8dff","#c08bff","#ffb020","#ff7a45","#ffe066","#22d39a","#36cfe0","#9be15d","#ff5673","#d0d8ea"];
function $(i){return document.getElementById(i)}
function num(v,d){return v===null||v===undefined?"-":Number(v).toLocaleString("en-US",{minimumFractionDigits:d,maximumFractionDigits:d})}
function dec(v){return Math.abs(v)>1000?0:2}
function pct(v){return v===null||v===undefined?"-":(v>0?"+":"")+num(v,2)+"%"}
function cls(v){return v>0?"up":v<0?"dn":""}
function ms(s){return Date.parse(String(s).slice(0,23).replace(" ","T")+"Z")}
function uniq(a){return Array.from(new Set(a))}
function names(){return uniq([].concat(((L&&L.latest)||[]).map(function(r){return r.AssetName}),((H&&H.risk)||[]).map(function(r){return r.AssetName}))).sort()}
function color(n){return COL[Math.max(0,names().indexOf(n))%COL.length]}
function chart(id,opt,replace){if(!window.echarts)return;var c=charts[id]||(charts[id]=echarts.init($(id)));
 opt.backgroundColor="transparent";opt.textStyle={color:MU};c.setOption(opt,!!replace)}
function axis(o){return Object.assign({axisLine:{lineStyle:{color:GR}},splitLine:{lineStyle:{color:GR}},axisLabel:{color:MU}},o)}
function grid(o){return Object.assign({left:10,right:20,top:30,bottom:10,containLabel:true},o)}

function table(id,rows,cols){
 var s=sorts[id],data=rows.slice();
 if(s)data.sort(function(a,b){var x=a[s.k],y=b[s.k];return(x>y?1:x<y?-1:0)*s.d});
 $(id).innerHTML="<tr>"+cols.map(function(c){return"<th data-k='"+c[0]+"'>"+c[1]+"</th>"}).join("")+"</tr>"+data.map(function(r){
  return"<tr>"+cols.map(function(c){var v=r[c[0]],t=c[2];
   if(t==="pct")return"<td class='"+cls(v)+"'>"+pct(v)+"</td>";
   if(t==="num")return"<td>"+num(v,2)+"</td>";
   if(t==="price")return"<td>"+num(v,dec(v))+"</td>";
   if(t==="date")return"<td>"+String(v).slice(0,19)+"</td>";
   return"<td>"+v+"</td>"}).join("")+"</tr>"}).join("");
 $(id).querySelectorAll("th").forEach(function(th){th.onclick=function(){var k=th.dataset.k,o=sorts[id];sorts[id]={k:k,d:o&&o.k===k?-o.d:-1};table(id,rows,cols)}})}

function bars(id,rows,key){
 var d=rows.slice().sort(function(a,b){return a[key]-b[key]});
 chart(id,{grid:grid({right:60,top:5}),tooltip:{valueFormatter:pct},xAxis:axis({type:"value"}),
  yAxis:axis({type:"category",data:d.map(function(r){return r.AssetName})}),
  series:[{type:"bar",data:d.map(function(r){return{value:r[key],itemStyle:{color:r[key]>=0?UP:DN,borderRadius:4},label:{position:r[key]>=0?"right":"left"}}}),
   label:{show:true,color:MU,formatter:function(p){return pct(p.value)}}}],animationDurationUpdate:800})}

function heat(id,xs,ys,cells,limit,fmt){
 chart(id,{grid:grid({bottom:55,top:5}),tooltip:{formatter:function(p){return ys[p.value[1]]+" | "+xs[p.value[0]]+"<br><b>"+fmt(p.value[2])+"</b>"}},
  xAxis:axis({type:"category",data:xs,axisLabel:{color:MU,rotate:xs.length>8?45:0,interval:0}}),yAxis:axis({type:"category",data:ys,inverse:true}),
  visualMap:{min:-limit,max:limit,calculable:true,orient:"horizontal",left:"center",bottom:0,textStyle:{color:MU},inRange:{color:[DN,"#111c33",UP]}},
  series:[{type:"heatmap",data:cells,label:{show:xs.length<=13,color:"#fff",fontSize:10,formatter:function(p){return fmt(p.value[2])}},itemStyle:{borderColor:"#050914",borderWidth:1}}]},true)}

function pivot(id,rows,xKey,yKey,vKey,limit,fmt,order){
 var xs=uniq(rows.slice().sort(function(a,b){var k=order||xKey;return a[k]>b[k]?1:a[k]<b[k]?-1:0}).map(function(r){return r[xKey]})),
  ys=uniq(rows.map(function(r){return r[yKey]})).sort();
 var cells=rows.filter(function(r){return r[vKey]!==null}).map(function(r){return[xs.indexOf(r[xKey]),ys.indexOf(r[yKey]),r[vKey]]});
 var lim=limit||Math.max.apply(null,cells.map(function(c){return Math.abs(c[2])}).concat(0.001));
 heat(id,xs,ys,cells,lim,fmt)}

var race={i:0,on:true,months:[]},intro=true;
function drawRace(){
 if(!H||document.querySelector(".page.on").id!=="perf")return;
 var keys=Object.keys(H.growth);
 if(!race.months.length){var set=[];keys.forEach(function(n){H.growth[n].forEach(function(p){set.push(p[0].slice(0,7))})});race.months=uniq(set).sort();
  race.maps={};keys.forEach(function(n){var m=race.maps[n]={};H.growth[n].forEach(function(p){m[p[0].slice(0,7)]=p[1]})});race.i=0;race.val={}}
 var month=race.months[race.i];if(!month)return;
 if(race.i===0)race.val={};
 keys.forEach(function(n){if(race.maps[n][month]!==undefined)race.val[n]=race.maps[n][month]});
 var shown=Object.keys(race.val);
 chart("cRace",{grid:grid({right:80,top:10}),xAxis:axis({type:"log",min:1,max:function(v){return v.max*1.3}}),
  yAxis:axis({type:"category",inverse:true,data:shown,animationDuration:250,animationDurationUpdate:250}),
  series:[{type:"bar",realtimeSort:true,data:shown.map(function(n){return{value:Math.max(race.val[n],1),itemStyle:{color:color(n),borderRadius:5}}}),
   label:{show:true,position:"right",valueAnimation:true,color:"#e8f0ff",formatter:function(p){return num(p.value,0)}}}],
  animationDuration:0,animationDurationUpdate:220,animationEasingUpdate:"linear",
  graphic:{elements:[{type:"text",right:90,bottom:40,style:{text:month,font:"bold 46px system-ui",fill:"#8296bb55"}}]}})}
setInterval(function(){if(race.on&&race.i<race.months.length-1){race.i++;drawRace()}},220);

function toast(html){var t=document.createElement("div");t.className="toast";t.innerHTML=html;$("toasts").appendChild(t);setTimeout(function(){t.remove()},5000)}
function countUp(){document.querySelectorAll(".tk .p").forEach(function(e){var to=+e.dataset.to,from=+e.dataset.from,start=null;if(to===from)return;
 requestAnimationFrame(function step(t){start=start||t;var k=Math.min((t-start)/900,1),v=from+(to-from)*(1-Math.pow(1-k,3));e.textContent=num(v,dec(to));if(k<1)requestAnimationFrame(step)})})}

function hist(a){return L.history.filter(function(r){return r.AssetName===a})}

function drawAsset(){
 var h=hist(sel),c=color(sel);
 chart("cLine",{grid:grid({bottom:45}),tooltip:{trigger:"axis"},xAxis:axis({type:"time"}),yAxis:axis({type:"value",scale:true}),
  dataZoom:[{type:"inside"},{type:"slider",height:18,bottom:5,borderColor:GR}],
  series:[{name:sel,type:"line",showSymbol:false,data:h.map(function(r){return[ms(r.event_time_utc),r.Price]}),lineStyle:{color:c,width:2},itemStyle:{color:c},areaStyle:{color:c,opacity:.12}}]});
 document.querySelectorAll(".tk").forEach(function(e){e.classList.toggle("sel",e.dataset.a===sel)})}

function spark(a){var v=hist(a).map(function(r){return r.Price});if(v.length<2)return"";
 var lo=Math.min.apply(null,v),rg=(Math.max.apply(null,v)-lo)||1;
 var p=v.map(function(y,i){return(i/(v.length-1)*150).toFixed(1)+","+(28-(y-lo)/rg*26).toFixed(1)}).join(" ");
 return"<svg viewBox='0 0 150 30' width='100%' height='30'><polyline fill='none' stroke='"+(v[v.length-1]>=v[0]?UP:DN)+"' stroke-width='1.5' points='"+p+"'/></svg>"}

function drawLive(){
 var st=L.status[0]||{},age=st.minutes_since_last_load,ok=age!==null&&age!==undefined&&age<=5;
 $("state").textContent=ok?"● LIVE":"● STALE: "+(age===undefined||age===null?"no data":age+" min since last load");
 $("state").className="chip "+(ok?"ok":"bad");$("events").textContent=num(st.total_events,0)+" events";$("clock").textContent="updated "+new Date().toLocaleTimeString();
 if(!L.latest.length)return;
 var sum={};L.summary.forEach(function(r){sum[r.AssetName]=r});
 var s=L.summary.slice().sort(function(a,b){return b.total_change_pct-a.total_change_pct}),badge={};
 function tag(r,t){if(r)badge[r.AssetName]=(badge[r.AssetName]||"")+"<em>"+t+"</em>"}
 tag(s[0],"🏆 Best");tag(s[s.length-1],"🔻 Worst");tag(L.summary.slice().sort(function(a,b){return b.stddev_event_move_pct-a.stddev_event_move_pct})[0],"⚡ Most volatile");
 if(!sel)sel=L.latest[0].AssetName;
 if($("sel").options.length!==L.latest.length){$("sel").innerHTML=L.latest.map(function(r){return"<option>"+r.AssetName+"</option>"}).join("");$("sel").value=sel}
 var moves=[];
 $("ticks").innerHTML=L.latest.map(function(r){var t=sum[r.AssetName]||{},old=prev[r.AssetName],flash="";prev[r.AssetName]=r.last_price;
  if(old!==undefined&&old!==r.last_price){flash=r.last_price>old?" flashUp":" flashDn";moves.push([r.AssetName,r.last_price,r.last_price-old])}
  var from=old===undefined?r.last_price*0.97:old;
  return"<div class='card tk"+flash+"' data-a='"+r.AssetName+"'><div class='n'>"+r.AssetName+" "+(badge[r.AssetName]||"")+"</div><div class='p' data-from='"+from+"' data-to='"+r.last_price+"'>"+num(r.last_price,dec(r.last_price))+"</div><div class='"+cls(t.total_change_pct)+"'>"+(t.total_change_pct>0?"▲ ":t.total_change_pct<0?"▼ ":"")+pct(t.total_change_pct)+" total</div>"+spark(r.AssetName)+"<div class='s'>"+String(r.last_event_time).slice(0,19)+" UTC</div></div>"}).join("");
 countUp();
 moves.slice(0,4).forEach(function(m){toast("<b>"+m[0]+"</b> <span class='"+cls(m[2])+"'>"+(m[2]>0?"▲":"▼")+" "+num(m[1],dec(m[1]))+"</span>")});
 $("ticks").classList.toggle("intro",intro);intro=false;
 document.querySelectorAll(".tk").forEach(function(e){e.onclick=function(){sel=e.dataset.a;$("sel").value=sel;drawAsset()}});
 if(document.querySelector(".page.on").id==="live")drawActive()}

function drawActive(){
 var p=document.querySelector(".page.on").id;
 if(p==="live"&&L&&L.latest.length){drawAsset();bars("cDay",L.day,"change_pct");
  table("tSum",L.summary,[["AssetName","Asset"],["price_range_pct","Range %","num"],["stddev_event_move_pct","Stddev %","num"],["biggest_up_move_pct","Biggest up","pct"],["biggest_down_move_pct","Biggest down","pct"]])}
 if(p==="health"&&L){var lt=L.latency.slice().sort(function(a,b){return String(a.event_hour)>String(b.event_hour)?1:-1});
  chart("cLat",{grid:grid(),tooltip:{trigger:"axis"},legend:{textStyle:{color:MU}},xAxis:axis({type:"category",data:lt.map(function(r){return String(r.event_hour).slice(5,16)})}),yAxis:axis({type:"log"}),
   series:[["Average","avg_seconds_to_warehouse",AC],["Max","max_seconds_to_warehouse",DN]].map(function(s){return{name:s[0],type:"line",itemStyle:{color:s[2]},data:lt.map(function(r){return Math.max(r[s[1]],0.1)})}})},true);
  table("tAct",L.activity,[["AssetName","Asset"],["AssetType","Type"],["events","Events"],["first_event","First event","date"],["last_event","Last event","date"]])}
 if(!H)return;
 if(p==="health")table("tCov",H.coverage,[["AssetName","Asset"],["first_date","From","date"],["last_date","To","date"],["n_rows","Rows"],["null_returns","Null returns"],["null_volatility","Null volatility"],["null_rolling_return","Null rolling"]]);
 if(p==="perf"){
  drawRace();
  chart("cDD",{grid:grid({top:45,bottom:45}),tooltip:{trigger:"axis",valueFormatter:function(v){return num(v,1)+"%"}},legend:{type:"scroll",textStyle:{color:MU}},
   xAxis:axis({type:"time"}),yAxis:axis({type:"value"}),dataZoom:[{type:"inside"},{type:"slider",height:18,bottom:8,borderColor:GR}],
   series:Object.keys(H.drawdown).sort().map(function(n){return{name:n,type:"line",showSymbol:false,itemStyle:{color:color(n)},lineStyle:{width:1.5},data:H.drawdown[n]}})});
  pivot("cYear",H.yearly,"calendar_year","AssetName","return_pct",100,function(v){return num(v,0)});
  table("tLast",H.last,[["AssetName","Asset"],["AssetType","Type"],["last_date","Date","date"],["last_price","Price","price"],["drawdown_from_peak_pct","From peak","pct"],["rolling_return_pct","Rolling return","pct"]])}
 if(p==="risk"){
  chart("cScatter",{grid:grid({right:70,bottom:30,left:25}),tooltip:{formatter:function(x){return"<b>"+x.name+"</b><br>Volatility "+num(x.value[0],1)+"%<br>CAGR "+num(x.value[1],1)+"%<br>Return/Risk "+num(x.value[2],2)+"<br>Max drawdown "+num(x.value[3],1)+"%"}},
   xAxis:axis({type:"value",scale:true,name:"Volatility %",nameLocation:"middle",nameGap:28}),yAxis:axis({type:"value",name:"CAGR %"}),
   series:[{type:"scatter",data:H.risk.map(function(r){return{name:r.AssetName,value:[r.annual_volatility_pct,r.cagr_pct,r.return_per_risk,r.max_drawdown_pct],symbolSize:14+Math.max(r.return_per_risk,0)*30,itemStyle:{color:color(r.AssetName),opacity:.85}}}),
   label:{show:true,position:"right",color:"#e8f0ff",formatter:"{b}"},labelLayout:{hideOverlap:true}}]},true);
  var diag=uniq(H.corr.map(function(r){return r.asset_x})).map(function(n){return{asset_x:n,asset_y:n,correlation:1}});
  pivot("cCorr",H.corr.concat(diag),"asset_x","asset_y","correlation",1,function(v){return num(v,2)});
  var per=uniq(H.crisis.map(function(r){return r.period_name})),as=uniq(H.crisis.map(function(r){return r.AssetName}));
  chart("cCrisis",{grid:grid({top:45}),tooltip:{trigger:"axis",valueFormatter:function(v){return v===null||v===undefined?"no data":pct(v)}},legend:{textStyle:{color:MU}},
   xAxis:axis({type:"category",data:as,axisLabel:{color:MU,interval:0,rotate:25}}),yAxis:axis({type:"value"}),
   series:per.map(function(n,i){return{name:n,type:"bar",itemStyle:{color:["#4d8dff","#c08bff","#ffb020"][i%3]},data:as.map(function(a){var r=H.crisis.find(function(x){return x.period_name===n&&x.AssetName===a});return r?r.return_pct:null})}})},true);
  table("tTypes",H.types,[["AssetType","Type"],["assets","Assets"],["avg_cagr_pct","Avg CAGR","pct"],["avg_volatility_pct","Avg vol %","num"],["worst_drawdown_pct","Worst DD","pct"]])}
 if(p==="season"){
  pivot("cMonth",H.month,"MonthName","AssetName","avg_daily_return_pct",0,function(v){return num(v,2)},"month_number");
  pivot("cDow",H.dow,"DayName","AssetName","avg_daily_return_pct",0,function(v){return num(v,2)},"DayOfWeek")}
}

function showErrors(){var m=[];["live","hist"].forEach(function(k){Object.keys(errs[k]).forEach(function(v){m.push(v+": "+errs[k][v])})});
 if(!window.echarts)m.push("Charts library did not load. Check the internet connection and refresh.");
 $("err").style.display=m.length?"block":"none";$("err").textContent=m.join(" | ")}
function get(url){return fetch(url).then(function(r){return r.json()}).then(function(j){if(j.fatal)throw new Error(j.fatal);return j})}
function loadLive(){get("/api/live").then(function(j){L=j;errs.live=j.errors;drawLive();if(document.querySelector(".page.on").id==="health")drawActive()})
 .catch(function(e){errs.live={database:e.message};$("state").textContent="● connection error";$("state").className="chip bad"})
 .then(function(){showErrors();setTimeout(loadLive,__REFRESH__*1000)})}
function loadHist(){get("/api/hist").then(function(j){H=j;race.months=[];errs.hist=j.errors;var p=document.querySelector(".page.on").id;if(p!=="live"&&p!=="health")drawActive();showErrors();setTimeout(loadHist,3600000)})
 .catch(function(e){errs.hist={history:e.message};showErrors();setTimeout(loadHist,30000)})}
document.querySelectorAll("nav button[data-p]").forEach(function(b){b.onclick=function(){
 document.querySelectorAll("nav button[data-p],.page").forEach(function(e){e.classList.remove("on")});b.classList.add("on");$(b.dataset.p).classList.add("on");
 drawActive();Object.values(charts).forEach(function(c){c.resize()})}});
$("sel").onchange=function(){sel=this.value;drawAsset()};
window.addEventListener("resize",function(){Object.values(charts).forEach(function(c){c.resize()})});
$("play").onclick=function(){race.on=!race.on;this.textContent=race.on?"⏸ Pause":"▶ Play"};
$("again").onclick=function(){race.i=0;race.on=true;$("play").textContent="⏸ Pause";drawRace()};
var tour=null;
$("tour").onclick=function(){var b=this;if(tour){clearInterval(tour);tour=null;b.textContent="▶ Auto tour";return}
 b.textContent="■ Stop tour";tour=setInterval(function(){var n=Array.from(document.querySelectorAll("nav button[data-p]")).filter(function(x){return x.dataset.p!=="guide"});var i=n.findIndex(function(x){return x.classList.contains("on")});n[(i+1)%n.length].click()},12000)};
$("full").onclick=function(){if(document.fullscreenElement)document.exitFullscreen();else document.documentElement.requestFullscreen()};
(function(){var c=$("bg"),x=c.getContext&&c.getContext("2d");if(!x||matchMedia("(prefers-reduced-motion:reduce)").matches)return;var P=[];
 function size(){c.width=innerWidth;c.height=innerHeight}size();addEventListener("resize",size);
 for(var i=0;i<60;i++)P.push([Math.random()*innerWidth,Math.random()*innerHeight,Math.random()-.5,Math.random()-.5]);
 (function frame(){x.clearRect(0,0,c.width,c.height);P.forEach(function(a,i){a[0]=(a[0]+a[2]*.4+c.width)%c.width;a[1]=(a[1]+a[3]*.4+c.height)%c.height;
  x.fillStyle="#4d8dff88";x.fillRect(a[0],a[1],2,2);
  for(var j=i+1;j<P.length;j++){var b=P[j],d=Math.hypot(a[0]-b[0],a[1]-b[1]);if(d<120){x.strokeStyle="rgba(77,141,255,"+(.18*(1-d/120))+")";x.beginPath();x.moveTo(a[0],a[1]);x.lineTo(b[0],b[1]);x.stroke()}}});
  requestAnimationFrame(frame)})()})();
document.querySelectorAll(".langs button").forEach(function(b){b.onclick=function(){
 document.querySelectorAll(".langs button").forEach(function(e){e.classList.toggle("on",e===b)});
 $("g-ar").hidden=b.dataset.l!=="ar";$("g-en").hidden=b.dataset.l!=="en"}});
loadLive();loadHist();
</script></body></html>"""

if __name__ == "__main__":
    threading.Timer(1.5, lambda: webbrowser.open("http://localhost:5000")).start()
    app.run(port=5000, threaded=True)








