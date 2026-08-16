"""HTML for the dashboard."""

PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8"/>
  <meta name="viewport" content="width=device-width, initial-scale=1"/>
  <title>TELP</title>
  <style>
    :root { color-scheme: dark; }
    body { font: 14px/1.45 ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
           background:#0f1419; color:#d6deeb; margin:0; padding:24px; }
    h1 { font-size:18px; font-weight:600; margin:0 0 4px; }
    .sub { color:#7aa2f7; margin-bottom:20px; }
    .grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(280px,1fr)); gap:16px; }
    .card { background:#1b2430; border:1px solid #243044; border-radius:8px; padding:14px 16px; }
    .card h2 { font-size:12px; text-transform:uppercase; letter-spacing:.06em;
               color:#9aa5b1; margin:0 0 10px; }
    table { width:100%; border-collapse:collapse; }
    th, td { text-align:left; padding:4px 6px; border-bottom:1px solid #243044; }
    th { color:#9aa5b1; font-weight:500; }
    .ok { color:#9ece6a; } .warn { color:#e0af68; } .muted { color:#9aa5b1; }
    .stat { font-size:22px; font-weight:600; }
  </style>
</head>
<body>
  <h1>TELP</h1>
  <div class="sub" id="status">loading…</div>
  <div class="grid">
    <div class="card"><h2>Cluster</h2><div id="cluster"></div></div>
    <div class="card"><h2>Hot revenue</h2><div id="hot"></div></div>
    <div class="card"><h2>Lake (cold)</h2><div id="lake"></div></div>
    <div class="card"><h2>Topics</h2><div id="topics"></div></div>
    <div class="card"><h2>Traces</h2><div id="traces"></div></div>
  </div>
<script>
async function refresh() {
  try {
    const r = await fetch('/api/snapshot');
    const d = await r.json();
    document.getElementById('status').textContent =
      (d.broker_ok ? 'broker connected' : 'broker unreachable') +
      ' · ' + new Date().toLocaleTimeString();
    const live = (d.live || []).join(', ') || '—';
    document.getElementById('cluster').innerHTML =
      '<div class="stat ' + (d.broker_ok ? 'ok' : 'warn') + '">' +
      (d.node_id || '?') + '</div><div class="muted">live: ' + live + '</div>' +
      '<div class="muted">groups: ' + ((d.groups||[]).length) +
      ' · max_lag=' + (d.max_lag || 0) +
      ' · bp_rejects=' + (d.backpressure_rejects || 0) + '</div>';
    const hot = d.hot || [];
    document.getElementById('hot').innerHTML = hot.length
      ? '<table><tr><th>region</th><th>count</th><th>rev</th></tr>' +
        hot.slice(0,8).map(x => '<tr><td>'+x.region+'</td><td>'+x.event_count+
        '</td><td>'+Number(x.revenue).toFixed(2)+'</td></tr>').join('') + '</table>' +
        '<div class="muted">total ' + Number(d.hot_total||0).toFixed(2) + '</div>'
      : '<span class="muted">no window metrics yet</span>';
    const lake = d.lake || {};
    const byType = Object.entries(lake.counts || {}).filter(([k]) => k !== 'total')
      .map(([k,v]) => k + '=' + v).join(' · ');
    const regions = (d.lake_revenue || []).map(x =>
      '<tr><td>'+x.region+'</td><td>'+x.purchases+'</td><td>'+
      Number(x.revenue).toFixed(2)+'</td></tr>').join('');
    document.getElementById('lake').innerHTML =
      '<div class="stat">'+ (lake.counts && lake.counts.total || 0) +'</div>' +
      '<div class="muted">events · ' + (byType || 'empty') + '</div>' +
      (regions ? '<table><tr><th>region</th><th>buy</th><th>rev</th></tr>'+regions+'</table>' : '');
    const topics = d.topics || [];
    document.getElementById('topics').innerHTML = topics.length
      ? topics.map(t => '<div><b>'+t.name+'</b> rf='+(t.replication_factor||1)+
        (t.schema_subject ? ' schema='+t.schema_subject : '') +
        '<div class="muted">hw='+JSON.stringify(t.high_water)+
        ' leaders='+JSON.stringify(t.leaders||[])+'</div></div>').join('')
      : '<span class="muted">no topics</span>';
    const tr = d.traces || {};
    const byName = Object.entries(tr.by_name || {}).map(([k,v]) => k + '=' + v).join(' · ');
    const recent = (tr.recent || []).slice(-6).reverse().map(s =>
      '<tr><td>'+s.name+'</td><td>'+(s.duration_ms||0)+'</td></tr>').join('');
    document.getElementById('traces').innerHTML =
      '<div class="stat">' + (tr.started || 0) + '</div>' +
      '<div class="muted">spans · ' + (byName || 'none yet') + '</div>' +
      (recent ? '<table><tr><th>name</th><th>ms</th></tr>'+recent+'</table>' : '');
  } catch (e) {
    document.getElementById('status').textContent = 'error: ' + e;
  }
}
refresh();
setInterval(refresh, 2000);
</script>
</body>
</html>
"""
