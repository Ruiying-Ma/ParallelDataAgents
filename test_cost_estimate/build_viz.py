import json
import sys as _sys
_PAIRS = _sys.argv[1] if len(_sys.argv) > 1 else "test_cost_estimate/pairs.json"
_OUT = _sys.argv[2] if len(_sys.argv) > 2 else "test_cost_estimate/accuracy_viz.html"
pairs = json.load(open(_PAIRS))
DATA = json.dumps(pairs, separators=(",", ":"))

TPL = r"""<title>Pass-Time Accuracy</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600&family=IBM+Plex+Sans:wght@400;500;600;700&display=swap">
<style>
:root{
  --bg:#eef1f5; --surface:#ffffff; --surface-2:#f7f9fb;
  --ink:#101720; --ink-2:#55606c; --muted:#8b95a1;
  --line:#e3e8ee; --grid:#eceff4;
  --accent:#2a78d6; --under:#2a78d6; --over:#e34948; --mid:#c8ccd2;
  --ok:#1baf7a; --band:rgba(16,23,32,.05);
  --mono:'IBM Plex Mono',ui-monospace,Menlo,monospace;
  --sans:'IBM Plex Sans',system-ui,sans-serif;
}
@media (prefers-color-scheme:dark){:root:not([data-theme="light"]){
  --bg:#0f1319; --surface:#171c23; --surface-2:#1c222b;
  --ink:#eef2f6; --ink-2:#aab4bf; --muted:#727d89;
  --line:#28303a; --grid:#20262f;
  --accent:#3987e5; --under:#3987e5; --over:#e66767; --mid:#3a424d;
  --ok:#199e70; --band:rgba(255,255,255,.06);
}}
:root[data-theme="dark"]{
  --bg:#0f1319; --surface:#171c23; --surface-2:#1c222b;
  --ink:#eef2f6; --ink-2:#aab4bf; --muted:#727d89;
  --line:#28303a; --grid:#20262f;
  --accent:#3987e5; --under:#3987e5; --over:#e66767; --mid:#3a424d;
  --ok:#199e70; --band:rgba(255,255,255,.06);
}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--ink);font-family:var(--sans);
  line-height:1.5;-webkit-font-smoothing:antialiased}
.wrap{max-width:1080px;margin:0 auto;padding:32px 24px 80px}
header{margin-bottom:24px}
h1{font-family:var(--mono);font-weight:600;font-size:26px;letter-spacing:-.01em;margin:0 0 4px}
.sub{color:var(--ink-2);max-width:65ch;font-size:14px}
.eyebrow{font-family:var(--mono);font-size:11px;letter-spacing:.14em;text-transform:uppercase;
  color:var(--muted);margin:0 0 8px}
.tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px;margin:22px 0 8px}
.tile{background:var(--surface);border:1px solid var(--line);border-radius:10px;padding:14px 16px}
.tile .v{font-family:var(--mono);font-size:24px;font-weight:600;line-height:1.1;font-variant-numeric:tabular-nums}
.tile .k{font-size:12px;color:var(--ink-2);margin-top:4px}
.tile .k b{color:var(--ink)}
section{margin-top:34px}
h2{font-family:var(--mono);font-size:15px;font-weight:600;margin:0 0 4px}
.note{color:var(--ink-2);font-size:13px;max-width:70ch;margin:0 0 14px}
.controls{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin:14px 0 18px}
.controls .lbl{font-family:var(--mono);font-size:11px;letter-spacing:.1em;text-transform:uppercase;color:var(--muted);margin-right:4px}
button.f{font-family:var(--mono);font-size:12px;padding:6px 11px;border-radius:7px;border:1px solid var(--line);
  background:var(--surface);color:var(--ink-2);cursor:pointer}
button.f[aria-pressed="true"]{background:var(--accent);border-color:var(--accent);color:#fff}
button.f:focus-visible{outline:2px solid var(--accent);outline-offset:2px}
.facets{display:grid;grid-template-columns:repeat(auto-fill,minmax(300px,1fr));gap:16px}
.facet{background:var(--surface);border:1px solid var(--line);border-radius:10px;padding:12px 12px 6px}
.facet h3{font-family:var(--mono);font-size:12.5px;font-weight:600;margin:0 0 2px}
.facet .cnt{font-family:var(--mono);font-size:11px;color:var(--muted);margin:0 0 6px}
.legend{display:flex;gap:16px;align-items:center;flex-wrap:wrap;font-size:12px;color:var(--ink-2);margin:10px 2px 0}
.swatch{display:inline-block;width:26px;height:9px;border-radius:2px;vertical-align:middle;margin-right:6px}
.strip{background:var(--surface);border:1px solid var(--line);border-radius:10px;padding:16px}
svg{display:block;width:100%;height:auto;overflow:visible}
text{font-family:var(--mono);fill:var(--ink-2)}
.tt{position:fixed;pointer-events:none;background:var(--surface);border:1px solid var(--line);
  border-radius:8px;padding:8px 10px;font-family:var(--mono);font-size:11.5px;color:var(--ink);
  box-shadow:0 6px 24px rgba(0,0,0,.18);opacity:0;transition:opacity .08s;z-index:10;max-width:260px;line-height:1.45}
.tt b{color:var(--accent)}
.tblwrap{overflow-x:auto;border:1px solid var(--line);border-radius:10px;background:var(--surface)}
table{border-collapse:collapse;width:100%;font-size:12.5px}
th,td{padding:7px 12px;text-align:right;white-space:nowrap;border-bottom:1px solid var(--grid);
  font-family:var(--mono);font-variant-numeric:tabular-nums}
th{position:sticky;top:0;background:var(--surface-2);color:var(--ink-2);font-weight:600;
  text-transform:uppercase;font-size:10.5px;letter-spacing:.08em;cursor:pointer}
td.l,th.l{text-align:left}
tbody tr:hover{background:var(--surface-2)}
.pill{display:inline-block;padding:1px 7px;border-radius:999px;font-size:10.5px;font-weight:600}
.pill.over{background:color-mix(in srgb,var(--over) 18%,transparent);color:var(--over)}
.pill.under{background:color-mix(in srgb,var(--under) 18%,transparent);color:var(--under)}
.pill.ok{background:color-mix(in srgb,var(--ok) 18%,transparent);color:var(--ok)}
.matrix{display:inline-grid;grid-template-columns:auto auto auto;gap:2px;font-family:var(--mono);font-size:13px;margin-top:6px}
.matrix .cell{background:var(--surface-2);border:1px solid var(--line);padding:10px 16px;text-align:center;min-width:64px}
.matrix .hd{background:transparent;border:none;color:var(--muted);font-size:11px;padding:4px 8px}
.matrix .v{font-size:18px;font-weight:600}
footer{margin-top:40px;color:var(--muted);font-size:12px;font-family:var(--mono)}
@media (prefers-reduced-motion:reduce){*{transition:none!important}}
</style>

<div class="wrap">
<header>
  <p class="eyebrow">duckloop &middot; cost_estimate vs actual &middot; sf100</p>
  <h1>Pass-Time Accuracy</h1>
  <p class="sub">Every point is one pass of a <span class="mono">con.loop</span> or <span class="mono">con.execute</span> call: the estimator's predicted time against what the pass actually took, on the sf100 workers. Perfect prediction sits on the diagonal; distance from it is the error.</p>
</header>

<div class="tiles" id="tiles"></div>

<section>
  <h2>Estimated vs actual time</h2>
  <p class="note">Log&ndash;log, shared scale across panels. The solid line is exact; the shaded bands are within 2&times; and 10&times;. Points above the diagonal are over-estimates, below are under-estimates. Color reinforces direction. Filter by task; hover a point for detail.</p>
  <div class="controls" id="taskfilter"><span class="lbl">Task</span></div>
  <div class="facets" id="facets"></div>
  <div class="legend">
    <span><span class="swatch" style="background:linear-gradient(90deg,var(--under),var(--mid),var(--over))"></span>under-estimate &rarr; exact &rarr; over-estimate</span>
    <span>bands: within 2&times; / 10&times;</span>
  </div>
</section>

<section>
  <h2>Estimate / actual ratio</h2>
  <p class="note">The ratio per pass type on a log axis; the reference line is 1&times; (exact). Box = median and interquartile range. This reads the systematic bias (is the estimator high or low?) and the spread, separately for materialization and query passes.</p>
  <div class="strip"><div id="strips"></div></div>
</section>

<section>
  <h2>Disk-spill prediction</h2>
  <p class="note" id="spillnote"></p>
  <div id="spill"></div>
</section>

<section>
  <h2>All pairs</h2>
  <p class="note">Every (estimate, actual) pair. Click a header to sort. Ratio &gt; 1 is an over-estimate.</p>
  <div class="tblwrap"><table id="tbl"><thead></thead><tbody></tbody></table></div>
</section>

<footer id="foot"></footer>
</div>
<div class="tt" id="tt"></div>

<script>
const DATA = __DATA__;
const FLOOR = 1e-3;               // 1 ms plotting floor for the log axes
const KINDS = [
  ["loop_query_p2","loop · small pass 2 (query)"],
  ["loop_mat_p3","loop · larger pass (materialize)"],
  ["loop_query_p3","loop · larger pass (query)"],
  ["exec_larger","exec · larger sample"],
  ["exec_full","exec · full data"],
];
const TASKS = [...new Set(DATA.map(d=>d.task))];
const TASKLBL = {correlated_pairs:"correlated_pairs",fd_hard:"fd_hard",
  gender_spending_pattern:"gsp",gender_spending_pattern_hard:"gsp_hard",
  habitual_returner_discovery:"habitual"};

// valid TIME pairs: both present, actual did not spill (spill => no real time)
const timePairs = DATA.filter(d=>d.est!=null&&d.act!=null&&!d.act_spill);
let activeTask = "all";

const css=k=>getComputedStyle(document.documentElement).getPropertyValue(k).trim();
const clamp=(x,a,b)=>Math.max(a,Math.min(b,x));
const L=v=>Math.log10(Math.max(v,FLOOR));
function fmtT(s){ if(s==null)return "—";
  if(s<1e-3)return (s*1e6).toFixed(0)+"us";
  if(s<1)return (s*1e3).toFixed(s<1e-2?1:0)+"ms";
  if(s<60)return s.toFixed(s<10?2:1)+"s";
  if(s<3600)return (s/60).toFixed(1)+"m";
  return (s/3600).toFixed(1)+"h"; }
function divColor(logr){ // logr=log10(est/act): 0 exact, + over(red), - under(blue)
  const t=clamp(logr,-1,1);
  const mid=css('--mid');
  const c=t<0?css('--under'):css('--over');
  return mixHex(mid,c,Math.abs(t));
}
function hx(h){h=h.replace('#','');if(h.length===3)h=[...h].map(c=>c+c).join('');
  return [parseInt(h.slice(0,2),16),parseInt(h.slice(2,4),16),parseInt(h.slice(4,6),16)];}
function mixHex(a,b,t){const A=hx(a),B=hx(b);
  const r=Math.round(A[0]+(B[0]-A[0])*t),g=Math.round(A[1]+(B[1]-A[1])*t),bl=Math.round(A[2]+(B[2]-A[2])*t);
  return `rgb(${r},${g},${bl})`;}

// shared domain across facets
const allT=[]; timePairs.forEach(d=>{allT.push(Math.max(d.est,FLOOR),Math.max(d.act,FLOOR));});
const dmin=Math.floor(L(Math.min(...allT))), dmax=Math.ceil(L(Math.max(...allT)));

const tt=document.getElementById('tt');
function showTip(html,x,y){tt.innerHTML=html;tt.style.opacity=1;
  const w=tt.offsetWidth,h=tt.offsetHeight;
  tt.style.left=Math.min(x+14,innerWidth-w-8)+'px';
  tt.style.top=Math.max(y-h-12,8)+'px';}
function hideTip(){tt.style.opacity=0;}

function svgEl(t,a){const e=document.createElementNS('http://www.w3.org/2000/svg',t);
  for(const k in a)e.setAttribute(k,a[k]);return e;}

function drawFacet(kind,label){
  const W=300,H=300,m={l:44,r:12,t:10,b:34};
  const iw=W-m.l-m.r, ih=H-m.t-m.b;
  const sx=v=>m.l+(L(v)-dmin)/(dmax-dmin)*iw;
  const sy=v=>m.t+ih-(L(v)-dmin)/(dmax-dmin)*ih;
  const svg=svgEl('svg',{viewBox:`0 0 ${W} ${H}`,role:'img'});
  const grid=css('--grid'), line=css('--line'), ink2=css('--ink-2'), band=css('--band');
  // gridlines + ticks at powers of 10
  for(let e=dmin;e<=dmax;e++){
    const gx=sx(Math.pow(10,e)), gy=sy(Math.pow(10,e));
    svg.appendChild(svgEl('line',{x1:gx,y1:m.t,x2:gx,y2:m.t+ih,stroke:grid,'stroke-width':1}));
    svg.appendChild(svgEl('line',{x1:m.l,y1:gy,x2:m.l+iw,y2:gy,stroke:grid,'stroke-width':1}));
    const lb=fmtT(Math.pow(10,e));
    const tx=svgEl('text',{x:gx,y:H-m.b+14,'text-anchor':'middle','font-size':9});tx.textContent=lb;svg.appendChild(tx);
    const ty=svgEl('text',{x:m.l-6,y:gy+3,'text-anchor':'end','font-size':9});ty.textContent=lb;svg.appendChild(ty);
  }
  // diagonal bands: within 10x then 2x (draw wider first)
  const corners=(off)=>{ // y=x*10^off across the box, clipped
    const pts=[]; const lo=dmin, hi=dmax;
    // line1: y=x+off ; line2 boundary
    return off;
  };
  function diagPoly(o1,o2,fill){
    // region between y=x+o1 and y=x+o2 (in log space), within [dmin,dmax]^2
    const P=[];
    const xs=[dmin,dmax];
    // upper boundary y=x+o2, lower y=x+o1 ; clip y to [dmin,dmax]
    const seg=(o)=>xs.map(x=>[x, clamp(x+o,dmin,dmax)]);
    const up=seg(o2), lo=seg(o1).reverse();
    const toXY=([lx,ly])=>[m.l+(lx-dmin)/(dmax-dmin)*iw, m.t+ih-(ly-dmin)/(dmax-dmin)*ih];
    const poly=[...up,...lo].map(toXY).map(p=>p.join(',')).join(' ');
    svg.appendChild(svgEl('polygon',{points:poly,fill:fill,stroke:'none'}));
  }
  diagPoly(-1,1,band);            // within 10x
  diagPoly(-Math.log10(2),Math.log10(2),band); // within 2x (double-shaded)
  // exact diagonal
  svg.appendChild(svgEl('line',{x1:sx(Math.pow(10,dmin)),y1:sy(Math.pow(10,dmin)),
    x2:sx(Math.pow(10,dmax)),y2:sy(Math.pow(10,dmax)),stroke:ink2,'stroke-width':1.5,'stroke-dasharray':'1 0'}));
  // axis titles
  const xt=svgEl('text',{x:m.l+iw/2,y:H-2,'text-anchor':'middle','font-size':9,fill:css('--muted')});xt.textContent='actual';svg.appendChild(xt);
  const yt=svgEl('text',{x:12,y:m.t+ih/2,'text-anchor':'middle','font-size':9,fill:css('--muted'),transform:`rotate(-90 12 ${m.t+ih/2})`});yt.textContent='estimated';svg.appendChild(yt);
  // points
  const pts=timePairs.filter(d=>d.pass_kind===kind && (activeTask==="all"||d.task===activeTask));
  pts.forEach(d=>{
    const x=sx(Math.max(d.est,FLOOR)), y=0; // placeholder
    const cx=sx(Math.max(d.act,FLOOR)), cy=sy(Math.max(d.est,FLOOR));
    const logr=Math.log10(Math.max(d.est,FLOOR)/Math.max(d.act,FLOOR));
    const c=svgEl('circle',{cx:cx,cy:cy,r:4,fill:divColor(logr),
      stroke:css('--surface'),'stroke-width':1.5,'fill-opacity':0.9});
    c.style.cursor='pointer';
    c.addEventListener('mousemove',ev=>showTip(
      `<b>${TASKLBL[d.task]}</b> &middot; ${d.card}${d.call?'/'+d.call:''}<br>`+
      `est ${fmtT(d.est)} &middot; act ${fmtT(d.act)}<br>`+
      `ratio ${(d.est/d.act).toFixed(2)}×`, ev.clientX,ev.clientY));
    c.addEventListener('mouseleave',hideTip);
    svg.appendChild(c);
  });
  const wrap=document.createElement('div');wrap.className='facet';
  wrap.innerHTML=`<h3>${label}</h3><div class="cnt">${pts.length} passes</div>`;
  wrap.appendChild(svg);
  return wrap;
}

function renderFacets(){
  const host=document.getElementById('facets');host.innerHTML='';
  KINDS.forEach(([k,l])=>host.appendChild(drawFacet(k,l)));
}

function drawStrips(){
  const host=document.getElementById('strips');host.innerHTML='';
  const rows=KINDS.length, rowH=46, W=900, m={l:150,r:20,t:10,b:26};
  const H=m.t+m.b+rows*rowH;
  const rmin=-2, rmax=2; // 0.01x .. 100x
  const sx=r=>m.l+(clamp(r,rmin,rmax)-rmin)/(rmax-rmin)*(W-m.l-m.r);
  const svg=svgEl('svg',{viewBox:`0 0 ${W} ${H}`});
  const grid=css('--grid'),ink2=css('--ink-2'),muted=css('--muted');
  // vertical gridlines at 0.01,0.1,1,10,100
  for(let e=rmin;e<=rmax;e++){
    const gx=sx(e);
    svg.appendChild(svgEl('line',{x1:gx,y1:m.t,x2:gx,y2:H-m.b,stroke:e===0?ink2:grid,'stroke-width':e===0?1.5:1}));
    const t=svgEl('text',{x:gx,y:H-8,'text-anchor':'middle','font-size':10});
    t.textContent=(Math.pow(10,e)+'').replace('0.01','0.01x').replace(/^1$/,'1×').replace('10','10×').replace('100','100×').replace('0.1','0.1×');
    if(e===0)t.textContent='1× exact';
    svg.appendChild(t);
  }
  KINDS.forEach(([k,l],i)=>{
    const cy=m.t+i*rowH+rowH/2;
    const lab=svgEl('text',{x:m.l-12,y:cy+3,'text-anchor':'end','font-size':10.5,fill:css('--ink')});
    lab.textContent=l;svg.appendChild(lab);
    const ps=timePairs.filter(d=>d.pass_kind===k&&(activeTask==="all"||d.task===activeTask));
    const rs=ps.map(d=>Math.log10(Math.max(d.est,FLOOR)/Math.max(d.act,FLOOR))).sort((a,b)=>a-b);
    // IQR box
    if(rs.length){
      const q=p=>rs[Math.min(rs.length-1,Math.floor(p*rs.length))];
      const q1=q(.25),q2=q(.5),q3=q(.75);
      svg.appendChild(svgEl('rect',{x:sx(q1),y:cy-11,width:Math.max(sx(q3)-sx(q1),1),height:22,
        fill:css('--band'),stroke:css('--line'),'stroke-width':1,rx:3}));
      svg.appendChild(svgEl('line',{x1:sx(q2),y1:cy-13,x2:sx(q2),y2:cy+13,stroke:css('--ink'),'stroke-width':2}));
    }
    ps.forEach((d,j)=>{
      const r=Math.log10(Math.max(d.est,FLOOR)/Math.max(d.act,FLOOR));
      const jit=((j*97)%rowH- rowH/2)*0.34;
      const c=svgEl('circle',{cx:sx(r),cy:cy+jit,r:3.2,fill:divColor(r),
        stroke:css('--surface'),'stroke-width':1,'fill-opacity':.85});
      c.style.cursor='pointer';
      c.addEventListener('mousemove',ev=>showTip(
        `<b>${TASKLBL[d.task]}</b> &middot; ${d.card}${d.call?'/'+d.call:''}<br>`+
        `est ${fmtT(d.est)} &middot; act ${fmtT(d.act)}<br>ratio ${(d.est/d.act).toFixed(2)}×`,ev.clientX,ev.clientY));
      c.addEventListener('mouseleave',hideTip);
      svg.appendChild(c);
    });
  });
  host.appendChild(svg);
}

function tiles(){
  const tp=timePairs.filter(d=>activeTask==="all"||d.task===activeTask);
  const ratios=tp.map(d=>Math.max(d.est,FLOOR)/Math.max(d.act,FLOOR)).sort((a,b)=>a-b);
  const med=ratios.length?ratios[Math.floor(ratios.length/2)]:NaN;
  const within=(f)=>tp.length?100*tp.filter(d=>{const r=Math.max(d.est,FLOOR)/Math.max(d.act,FLOOR);return r>=1/f&&r<=f;}).length/tp.length:0;
  const spillPairs=DATA.filter(d=>d.est_spill!=null&&d.act_spill!=null&&(activeTask==="all"||d.task===activeTask));
  const fp=spillPairs.filter(d=>d.est_spill&&!d.act_spill).length;
  const T=[
    [tp.length,"time pairs<br><b>"+ (activeTask==="all"?"all tasks":TASKLBL[activeTask]) +"</b>"],
    [med.toFixed(2)+"×","median est / actual"],
    [within(2).toFixed(0)+"%","within 2×"],
    [within(10).toFixed(0)+"%","within 10×"],
    [fp,"spill false alarms"],
  ];
  document.getElementById('tiles').innerHTML=T.map(([v,k])=>
    `<div class="tile"><div class="v">${v}</div><div class="k">${k}</div></div>`).join('');
}

function spillView(){
  const sp=DATA.filter(d=>d.est_spill!=null&&d.act_spill!=null);
  const cnt=(e,a)=>sp.filter(d=>d.est_spill===e&&d.act_spill===a).length;
  document.getElementById('spillnote').innerHTML=
    `Spilling was disabled on every tier, so an <b>actual spill</b> means the pass raised the spill error. `+
    `Across ${sp.length} pairs, <b>no pass actually spilled</b>; the estimator flagged &ldquo;(possible disk spill)&rdquo; on ${cnt(true,false)+cnt(true,true)} &mdash; all false alarms. The prediction is near-degenerate here.`;
  document.getElementById('spill').innerHTML=
    `<div class="matrix">
      <div class="cell hd"></div><div class="cell hd">actual: no spill</div><div class="cell hd">actual: spill</div>
      <div class="cell hd">est: spill</div><div class="cell"><span class="v">${cnt(true,false)}</span><br>false alarm</div><div class="cell"><span class="v">${cnt(true,true)}</span><br>hit</div>
      <div class="cell hd">est: no spill</div><div class="cell"><span class="v">${cnt(false,false)}</span><br>correct</div><div class="cell"><span class="v">${cnt(false,true)}</span><br>miss</div>
    </div>`;
}

let sortKey='ratio',sortDir=-1;
function table(){
  const cols=[["task","task",1],["card","card",1],["call","call",0],["pass_kind","pass",1],
    ["est","est",0],["act","act",0],["ratio","ratio",0],["dir","dir",1]];
  const rows=DATA.map(d=>({...d,
    ratio:(d.est!=null&&d.act!=null&&d.act>0)?d.est/d.act:null,
    dir:(d.act_spill?"actual-spill":(d.est==null||d.act==null?"—":
        ((d.est/Math.max(d.act,FLOOR))>1?"over":"under")))}));
  rows.sort((a,b)=>{let x=a[sortKey],y=b[sortKey];
    if(x==null)x=-Infinity;if(y==null)y=-Infinity;
    if(typeof x==='string')return sortDir*x.localeCompare(y);return sortDir*(x-y);});
  document.querySelector('#tbl thead').innerHTML='<tr>'+cols.map(([k,l,left])=>
    `<th class="${left?'l':''}" data-k="${k}">${l}</th>`).join('')+'</tr>';
  document.querySelector('#tbl tbody').innerHTML=rows.map(d=>{
    const pc=d.dir==='over'?'over':d.dir==='under'?'under':'ok';
    return `<tr>
      <td class="l">${TASKLBL[d.task]}</td><td class="l">${d.card}</td><td>${d.call}</td>
      <td class="l">${d.pass_kind}</td>
      <td>${fmtT(d.est)}</td><td>${fmtT(d.act)}</td>
      <td>${d.ratio!=null?d.ratio.toFixed(2)+'×':'—'}</td>
      <td><span class="pill ${pc}">${d.dir}</span></td></tr>`;}).join('');
  document.querySelectorAll('#tbl th').forEach(th=>th.onclick=()=>{
    const k=th.dataset.k; sortDir=(sortKey===k)?-sortDir:-1; sortKey=k; table();});
}

function filterBar(){
  const host=document.getElementById('taskfilter');
  const mk=(id,lbl)=>{const b=document.createElement('button');b.className='f';b.textContent=lbl;
    b.setAttribute('aria-pressed',activeTask===id);b.onclick=()=>{activeTask=id;redraw();};return b;};
  host.appendChild(mk("all","all"));
  TASKS.forEach(t=>host.appendChild(mk(t,TASKLBL[t])));
}
function redraw(){
  document.querySelectorAll('#taskfilter button').forEach(b=>
    b.setAttribute('aria-pressed', (b.textContent==='all'?'all':Object.keys(TASKLBL).find(k=>TASKLBL[k]===b.textContent))===activeTask));
  tiles();renderFacets();drawStrips();
}
document.getElementById('foot').textContent=
  `${DATA.length} pairs · ${timePairs.length} with a real actual time · 5 pass types · sf100, mem 24GB / 4 threads, cold cache`;
filterBar();tiles();renderFacets();drawStrips();spillView();table();
addEventListener('resize',()=>{renderFacets();drawStrips();});
</script>
"""
open(_OUT,"w").write(TPL.replace("__DATA__", DATA))
print("wrote", _OUT, len(TPL), "bytes template")
