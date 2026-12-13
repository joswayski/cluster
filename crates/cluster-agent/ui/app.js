'use strict';
// cluster admin UI: dependency-free, read-only by default. Every value from the API is
// rendered with textContent or SVG attributes, never parsed as HTML.

const TOKEN_KEY = 'cluster_admin_token';
const REFRESH_MS = 5000;
const SVG_NS = 'http://www.w3.org/2000/svg';
const TABS = [
  ['overview', 'Overview'], ['topology', 'Topology'], ['services', 'Services'],
  ['instances', 'Instances'], ['routes', 'Routes'], ['deployments', 'Deployments'],
  ['cron', 'Cron'], ['secrets', 'Secrets'], ['events', 'Events'],
];

const S = {
  token: localStorage.getItem(TOKEN_KEY) || '',
  needsLogin: false,
  data: null, fetchedAt: 0, error: '',
  metrics: null, prevMetrics: null,
  view: 'overview', paused: false, filter: '', topoSel: null,
};

// ---------- DOM helpers ----------
function h(tag, attrs, ...kids) {
  const el = document.createElement(tag);
  setAttrs(el, attrs);
  append(el, kids);
  return el;
}
function s(tag, attrs, ...kids) {
  const el = document.createElementNS(SVG_NS, tag);
  setAttrs(el, attrs);
  append(el, kids);
  return el;
}
function setAttrs(el, attrs) {
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v == null || v === false) continue;
    if (k.startsWith('on')) el.addEventListener(k.slice(2), v);
    else if (k === 'class') el.setAttribute('class', v);
    else if (k === 'text') el.textContent = v;
    else el.setAttribute(k, v === true ? '' : String(v));
  }
}
function append(el, kids) {
  for (const k of kids.flat(Infinity)) {
    if (k == null || k === false) continue;
    el.append(k instanceof Node ? k : document.createTextNode(String(k)));
  }
}
const $ = (id) => document.getElementById(id);

// ---------- formatting ----------
function serverNow() {
  if (!S.data) return Date.now();
  return Date.parse(S.data.generated_at) + (Date.now() - S.fetchedAt);
}
function ago(ts) {
  if (!ts) return '-';
  const sec = Math.max(0, Math.round((serverNow() - Date.parse(ts)) / 1000));
  return dur(sec) + ' ago';
}
function dur(sec) {
  if (sec < 60) return sec + 's';
  if (sec < 3600) return Math.floor(sec / 60) + 'm' + (sec % 60 ? ' ' + (sec % 60) + 's' : '');
  if (sec < 86400) return Math.floor(sec / 3600) + 'h ' + Math.floor((sec % 3600) / 60) + 'm';
  return Math.floor(sec / 86400) + 'd ' + Math.floor((sec % 86400) / 3600) + 'h';
}
function between(a, b) {
  if (!a || !b) return '-';
  return dur(Math.max(0, Math.round((Date.parse(b) - Date.parse(a)) / 1000)));
}
function when(ts) {
  if (!ts) return '-';
  return h('span', { title: new Date(ts).toLocaleString() }, ago(ts));
}
function shortImage(img) {
  if (!img) return '-';
  const last = img.split('/').pop();
  return last.length > 48 ? last.slice(0, 45) + '…' : last;
}
function img(imgRef) { return h('code', { title: imgRef || '' }, shortImage(imgRef)); }
function short(hash, n = 8) { return hash ? hash.slice(0, n) : '-'; }
function badge(status, text) { return h('span', { class: 'badge st-' + String(status).replace(/[^a-z_]/g, '') }, text || String(status).replace(/_/g, ' ')); }
function slotBadge(slot) { return h('span', { class: 'slot slot-' + slot }, slot); }
function stripAnsi(t) { return t.replace(/\x1b\[[0-9;?]*[A-Za-z]/g, ''); }
function plural(n, w) { return n + ' ' + w + (n === 1 ? '' : 's'); }

function table(cols, rows, empty) {
  if (!rows.length) return h('p', { class: 'empty' }, empty || 'Nothing here.');
  return h('div', { class: 'tablewrap' }, h('table', {},
    h('thead', {}, h('tr', {}, cols.map((c) => h('th', {}, c)))),
    h('tbody', {}, rows)));
}
function tr(cells, attrs) { return h('tr', attrs, cells.map((c) => h('td', {}, c))); }
function btn(label, onclick, cls) { return h('button', { class: 'btn ' + (cls || ''), onclick }, label); }
function link(label, onclick) { return h('a', { href: '#', class: 'lnk', onclick: (e) => { e.preventDefault(); onclick(); } }, label); }

// ---------- API ----------
async function api(path, opts = {}) {
  // `x-cluster-ui` marks requests from this page; the server requires it on actions so
  // another site can't trigger them with a form post that carries the Access cookie.
  const headers = { 'x-cluster-ui': '1', ...(opts.headers || {}) };
  if (S.token) headers.authorization = 'Bearer ' + S.token;
  const res = await fetch(path, { ...opts, headers });
  if (res.status === 401) {
    const hadToken = Boolean(S.token);
    logout(hadToken ? 'That token was rejected.' : '');
    throw new Error('unauthorized');
  }
  if (!res.ok) throw new Error((await res.text()) || res.status + ' ' + res.statusText);
  return res;
}

let refreshing = false;
async function refresh() {
  // One poll at a time: when the server is slow, overlapping polls would pile up, use up
  // the browser's connections, and could land out of order over newer data.
  if (refreshing || (S.needsLogin && !S.token)) return;
  refreshing = true;
  try {
    await refreshOnce();
  } finally {
    refreshing = false;
  }
}

async function refreshOnce() {
  try {
    const res = await api('/v1/ui/overview');
    S.needsLogin = false;
    S.data = await res.json();
    S.fetchedAt = Date.now();
    S.error = '';
  } catch (e) {
    if (e.message !== 'unauthorized') S.error = e.message;
  }
  if (['routes', 'topology', 'overview'].includes(S.view) && !S.needsLogin) await refreshMetrics();
  render();
}

async function refreshMetrics() {
  try {
    const m = await (await api('/v1/ui/metrics')).json();
    S.prevMetrics = S.metrics;
    S.metrics = m;
  } catch (e) { /* metrics are optional */ }
}

// Aggregates per-node Pingora counters into per-route totals plus request rate since the last poll.
function routeStats() {
  const out = {};
  if (!S.metrics) return out;
  const sum = (m) => {
    const acc = {};
    for (const n of Object.values(m.nodes || {})) {
      if (!n.ok) continue;
      for (const [k, v] of Object.entries(n.routes || {})) {
        const a = acc[k] || (acc[k] = { requests: 0, s2: 0, s4: 0, s5: 0, lat: 0, latN: 0, max: 0 });
        a.requests += v.requests; a.s2 += v.status_2xx; a.s4 += v.status_4xx; a.s5 += v.status_5xx;
        // WebSocket upgrades count as requests but not as latency samples.
        a.lat += v.total_latency_ms; a.latN += v.latency_samples ?? v.requests; a.max = Math.max(a.max, v.max_latency_ms);
      }
    }
    return acc;
  };
  const cur = sum(S.metrics);
  const prev = S.prevMetrics ? sum(S.prevMetrics) : null;
  const secs = S.prevMetrics ? (Date.parse(S.metrics.at) - Date.parse(S.prevMetrics.at)) / 1000 : 0;
  for (const [k, a] of Object.entries(cur)) {
    const p = prev && prev[k];
    const dReq = p ? a.requests - p.requests : 0;
    out[k] = {
      ...a,
      avg: a.latN ? a.lat / a.latN : 0,
      rps: p && secs > 0 && dReq >= 0 ? dReq / secs : null,
      errRate: a.requests ? a.s5 / a.requests : 0,
    };
  }
  return out;
}

// Matches the proxy's stats key: host lowercased, without port or trailing dot, then path.
function routeKey(r) {
  let host = r.host.trim().toLowerCase();
  if (host.startsWith('[')) host = host.slice(0, host.indexOf(']') + 1) || host;
  else if (host.split(':').length === 2 && /^\d+$/.test(host.split(':')[1])) host = host.split(':')[0];
  if (!host.startsWith('[') && host.endsWith('.')) host = host.slice(0, -1);
  return host + r.path;
}

// ---------- derived model ----------
function model() {
  const d = S.data;
  const svc = new Map(d.services.map((x) => [x.name, x]));
  const byService = new Map(d.services.map((x) => [x.name, []]));
  for (const i of d.instances) (byService.get(i.service_name) || byService.set(i.service_name, []).get(i.service_name)).push(i);
  const routesBy = new Map();
  for (const r of d.routes) (routesBy.get(r.service_name) || routesBy.set(r.service_name, []).get(r.service_name)).push(r);
  const nodeAge = (n) => (serverNow() - Date.parse(n.last_heartbeat_at)) / 1000;
  const health = (name) => {
    const s = svc.get(name);
    const live = byService.get(name) || [];
    const healthy = live.filter((i) => i.status === 'healthy');
    const current = healthy.filter((i) => i.config_hash === s.config_hash);
    let state = 'healthy';
    if (s.replicas === 0) state = 'stopped';
    else if (!healthy.length) state = 'failed';
    else if (current.length < s.replicas) state = live.some((i) => i.status === 'starting') ? 'starting' : 'degraded';
    return { state, live, healthy, current };
  };
  return { svc, byService, routesBy, nodeAge, health };
}

function attention(m) {
  const d = S.data;
  const items = [];
  const add = (level, text, go) => items.push({ level, text, go });
  if (d.db_error) add('err', 'Postgres query failed: ' + d.db_error);
  for (const n of d.nodes) {
    const age = m.nodeAge(n);
    if (n.status !== 'ready') add(n.status === 'offline' ? 'err' : 'warn', `Node ${n.id} is ${n.status}`, () => go('overview'));
    else if (age > 15) add(age > 60 ? 'err' : 'warn', `Node ${n.id} last heartbeat ${dur(Math.round(age))} ago`, () => go('overview'));
  }
  if (!d.leader) add('warn', 'No node holds the leader lease');
  for (const s of d.services) {
    const hl = m.health(s.name);
    if (hl.state === 'failed') add('err', `${s.name}: no healthy instances (want ${s.replicas})`, () => openService(s.name));
    else if (hl.state === 'degraded') add('warn', `${s.name}: ${hl.current.length}/${s.replicas} healthy on current config`, () => openService(s.name));
    const staleSecrets = hl.live.filter((i) => s.secret_refs.length && i.secrets_digest !== s.secrets_digest);
    if (staleSecrets.length) add('info', `${s.name}: ${plural(staleSecrets.length, 'instance')} still on an older secret version`, () => openService(s.name));
  }
  for (const r of d.routes) {
    const live = (m.byService.get(r.service_name) || []).filter((i) => i.status === 'healthy');
    for (const slot of ['blue', 'green']) {
      if (r[slot + '_weight'] > 0 && !live.some((i) => i.slot === slot)) {
        add('err', `Route ${r.host}${r.path} sends ${r[slot + '_weight']}% to ${slot} but ${r.service_name} has no healthy ${slot} instance`, () => go('routes'));
      }
    }
  }
  for (const dep of d.deployments || []) {
    if (dep.status === 'in_progress' || dep.status === 'awaiting_cutover') add('info', `${dep.service_name}: deployment #${dep.id} ${dep.status.replace('_', ' ')}`, () => go('deployments'));
  }
  const hourAgo = serverNow() - 3600e3;
  // One line per service: a crash loop would otherwise list every failed attempt.
  const failures = new Map();
  for (const i of d.recent_instances || []) {
    if (i.status !== 'failed' || Date.parse(i.updated_at) <= hourAgo) continue;
    const f = failures.get(i.service_name);
    if (f) f.count++; else failures.set(i.service_name, { count: 1, latest: i });
  }
  for (const [name, { count, latest: i }] of failures) {
    const what = count > 1 ? `${count} instance failures in the last hour, latest` : 'instance failed';
    add('warn', `${name}: ${what} on ${i.node_id} (${i.exit_reason || 'exit ' + i.exit_code}) ${ago(i.updated_at)}`, () => openLogs(i));
  }
  const dayAgo = serverNow() - 86400e3;
  const seen = new Set();
  for (const r of d.cron_runs || []) {
    if ((r.status === 'failed' || r.status === 'timed_out') && Date.parse(r.started_at) > dayAgo && !seen.has(r.cron_job_name)) {
      seen.add(r.cron_job_name);
      add('warn', `Cron ${r.cron_job_name}: last failure ${r.status.replace('_', ' ')} ${ago(r.started_at)}`, () => go('cron'));
    }
  }
  return items;
}

// ---------- shell ----------
function go(view) { location.hash = view; }

function logout(msg) {
  S.token = '';
  S.needsLogin = true;
  localStorage.removeItem(TOKEN_KEY);
  S.data = null;
  renderLogin(msg);
}

function renderLogin(msg) {
  $('tabs').replaceChildren();
  $('meta').replaceChildren();
  $('banner').replaceChildren();
  const input = h('input', { type: 'password', placeholder: 'CLUSTER_ADMIN_TOKEN', autocomplete: 'current-password', required: true });
  const form = h('form', { class: 'login', onsubmit: (e) => {
    e.preventDefault();
    S.token = input.value.trim();
    S.needsLogin = false;
    localStorage.setItem(TOKEN_KEY, S.token);
    refresh();
  } },
  h('h1', {}, 'cluster admin'),
  h('p', {}, 'Paste the node admin token. It stays in this browser and is sent only to this node.'),
  msg ? h('p', { class: 'err' }, msg) : null,
  input, h('button', { class: 'btn primary', type: 'submit' }, 'Sign in'));
  $('view').replaceChildren(form);
  input.focus();
}

function renderChrome() {
  const d = S.data;
  $('tabs').replaceChildren(...TABS.map(([id, label]) => h('a', { href: '#' + id, class: S.view === id ? 'on' : '' }, label)));
  const snapAge = Math.round((serverNow() - Date.parse(d.snapshot_captured_at)) / 1000);
  $('meta').replaceChildren(
    h('span', { title: 'Cluster revision' }, 'rev ' + d.revision),
    h('span', { title: 'Node serving this page' }, 'via ' + d.served_by),
    h('span', { class: snapAge > 10 ? 'warn' : '', title: 'Age of the snapshot this node reconciles from' }, 'snapshot ' + dur(snapAge)),
    btn(S.paused ? 'Resume' : 'Pause', () => { S.paused = !S.paused; render(); }, 'ghost'),
    S.token ? btn('Sign out', () => logout(), 'ghost') : h('a', { href: '/cdn-cgi/access/logout', class: 'btn ghost' }, 'Sign out'),
  );
  const banners = [];
  if (S.error) banners.push(h('div', { class: 'banner err' }, 'Refresh failed: ' + S.error + ' (showing last data)'));
  if (d.db_error) banners.push(h('div', { class: 'banner warn' }, 'Postgres is unreachable from ' + d.served_by + '; nodes, services, instances, and routes come from its local snapshot cache.'));
  $('banner').replaceChildren(...banners);
}

function render() {
  if (S.needsLogin && !S.token) return renderLogin();
  if (!S.data) {
    $('view').replaceChildren(h('p', { class: S.error ? 'err pad' : 'empty pad' }, S.error ? 'Could not load the cluster: ' + S.error : 'Loading…'));
    return;
  }
  // Keep focus and caret in the filter box across re-renders.
  const active = document.activeElement;
  const focusId = active && active.id;
  const caret = active && active.selectionStart;
  const scroll = { x: 0, y: 0 };
  const wrap = document.querySelector('.topowrap');
  if (wrap) { scroll.x = wrap.scrollLeft; scroll.y = wrap.scrollTop; }

  renderChrome();
  const m = model();
  const views = { overview, topology, services, instances, routes, deployments, cron, secrets, events };
  $('view').replaceChildren((views[S.view] || overview)(m));

  const w2 = document.querySelector('.topowrap');
  if (w2) { w2.scrollLeft = scroll.x; w2.scrollTop = scroll.y; }
  if (focusId && $(focusId)) { const el = $(focusId); el.focus(); if (caret != null) el.setSelectionRange(caret, caret); }
  if (S.drawerRender) S.drawerRender();
}

// ---------- views ----------
function kpi(label, value, sub, cls) {
  return h('div', { class: 'kpi ' + (cls || '') }, h('div', { class: 'kpi-v' }, value), h('div', { class: 'kpi-l' }, label), sub ? h('div', { class: 'kpi-s' }, sub) : null);
}

function nodeCard(n, m) {
  const d = S.data;
  const age = Math.round(m.nodeAge(n));
  const live = d.instances.filter((i) => i.node_id === n.id);
  const memUsed = live.reduce((a, i) => a + ((m.svc.get(i.service_name) || {}).memory_mb || 0), 0);
  const metricsNode = S.metrics && S.metrics.nodes[n.id];
  return h('div', { class: 'card node' },
    h('div', { class: 'row' }, h('strong', {}, n.id), badge(n.status), d.leader === n.id ? h('span', { class: 'badge leader', title: 'Holds the Postgres leader lease: placement, rollouts, cron ownership' }, 'leader') : null),
    h('dl', {},
      h('dt', {}, 'AZ'), h('dd', {}, n.az),
      h('dt', {}, 'Capacity'), h('dd', {}, (n.cpu_millicores / 1000) + ' vCPU · ' + (n.memory_mb / 1024).toFixed(1) + ' GiB'),
      h('dt', {}, 'Reserved'), h('dd', {}, memUsed + ' MiB by ' + plural(live.length, 'instance'), meter(memUsed / Math.max(1, n.memory_mb))),
      h('dt', {}, 'Heartbeat'), h('dd', { class: age > 15 ? 'warn' : '' }, dur(age) + ' ago'),
      h('dt', {}, 'Addresses'), h('dd', {}, h('code', {}, n.vpc_ip), n.tailscale_ip ? [' · ', h('code', { title: 'Tailscale' }, n.tailscale_ip)] : null, ' :' + n.admin_port),
      h('dt', {}, 'Agent'), h('dd', {}, 'v' + n.agent_version),
      metricsNode && !metricsNode.ok ? [h('dt', {}, 'Admin API'), h('dd', { class: 'err' }, metricsNode.error)] : null,
    ));
}

function meter(frac) {
  const el = h('span', { class: 'meter' }, h('span', {}));
  el.firstChild.style.width = Math.min(100, Math.round(frac * 100)) + '%';
  if (frac > 0.85) el.classList.add('hot');
  return el;
}

function overview(m) {
  const d = S.data;
  const ready = d.nodes.filter((n) => n.status === 'ready').length;
  const healthySvcs = d.services.filter((x) => m.health(x.name).state === 'healthy').length;
  const healthyInst = d.instances.filter((i) => i.status === 'healthy').length;
  const items = attention(m);
  const stats = routeStats();
  const totalRps = Object.values(stats).reduce((a, x) => a + (x.rps || 0), 0);
  return h('div', {},
    h('section', { class: 'kpis' },
      kpi('nodes ready', ready + '/' + d.nodes.length, d.leader ? 'leader ' + d.leader : 'no leader', ready < d.nodes.length ? 'warn' : ''),
      kpi('services healthy', healthySvcs + '/' + d.services.length, null, healthySvcs < d.services.length ? 'warn' : ''),
      kpi('instances healthy', healthyInst + '/' + d.instances.length),
      kpi('routes', d.routes.length, S.metrics ? totalRps.toFixed(1) + ' req/s' : null),
      kpi('cron jobs', (d.cron_jobs || []).length, (d.cron_jobs || []).filter((j) => j.suspended).length + ' suspended'),
    ),
    h('section', {}, h('h2', {}, 'Needs attention'),
      items.length
        ? h('ul', { class: 'attn' }, items.map((it) => h('li', { class: it.level }, it.go ? link(it.text, it.go) : it.text)))
        : h('p', { class: 'ok-msg' }, 'Everything looks healthy.')),
    h('section', {}, h('h2', {}, 'Nodes'), h('div', { class: 'cards' }, d.nodes.map((n) => nodeCard(n, m)))),
    h('section', {}, h('h2', {}, 'Services'), servicesTable(m)),
    h('section', {}, h('h2', {}, 'Latest events'), eventsTable(d.events.slice(0, 8))),
  );
}

function servicesTable(m) {
  const d = S.data;
  return table(['Service', 'Health', 'Strategy', 'Image', 'Routes', 'Depends on', 'Updated'],
    d.services.map((x) => {
      const hl = m.health(x.name);
      const routes = m.routesBy.get(x.name) || [];
      return tr([
        link(x.name, () => openService(x.name)),
        [badge(hl.state), ' ', hl.healthy.length + '/' + x.replicas],
        [x.strategy, ' ', x.strategy === 'blue-green' ? slotBadge(x.active_slot) : null],
        img(x.image),
        routes.length ? routes.map((r) => h('div', {}, h('code', {}, r.host + r.path))) : h('span', { class: 'dim' }, x.container_port ? 'internal' : 'worker'),
        x.depends_on.length ? x.depends_on.join(', ') : '-',
        when(x.updated_at),
      ]);
    }));
}

function services(m) {
  return h('div', {}, h('h2', {}, 'Services'), servicesTable(m));
}

function instanceRows(list, m, ended) {
  return list.map((i) => {
    const s = m.svc.get(i.service_name);
    const stale = !ended && s && i.config_hash !== s.config_hash;
    return tr([
      link(i.service_name, () => openService(i.service_name)),
      i.node_id,
      slotBadge(i.slot),
      [String(i.generation), stale ? h('span', { class: 'badge st-draining', title: 'Config hash differs from the service; a rollout will replace it' }, 'outdated') : null],
      badge(i.status),
      ended ? (i.exit_reason || '-') + (i.exit_code != null ? ' (' + i.exit_code + ')' : '') : (i.host_port ? ':' + i.host_port : '-'),
      ended ? when(i.updated_at) : when(i.started_at),
      img(i.image),
      btn('Logs', () => openLogs(i), 'sm'),
    ], { title: i.id });
  });
}

function instances(m) {
  const d = S.data;
  return h('div', {},
    h('h2', {}, 'Live instances'),
    table(['Service', 'Node', 'Slot', 'Gen', 'Status', 'Port', 'Started', 'Image', ''], instanceRows(d.instances, m, false), 'No live instances.'),
    h('h2', {}, 'Recently ended'),
    table(['Service', 'Node', 'Slot', 'Gen', 'Status', 'Exit', 'Ended', 'Image', ''], instanceRows(d.recent_instances || [], m, true), 'No stopped or failed instances.'));
}

function weights(r) {
  const bar = h('span', { class: 'wbar', title: `blue ${r.blue_weight}% · green ${r.green_weight}%` }, h('span', { class: 'wb' }), h('span', { class: 'wg' }));
  const total = r.blue_weight + r.green_weight || 1;
  bar.children[0].style.width = (100 * r.blue_weight / total) + '%';
  bar.children[1].style.width = (100 * r.green_weight / total) + '%';
  return h('span', { class: 'weights' }, bar, ` ${r.blue_weight}/${r.green_weight}`);
}

function routes(m) {
  const d = S.data;
  const stats = routeStats();
  const failed = S.metrics ? Object.entries(S.metrics.nodes).filter(([, v]) => !v.ok) : [];
  return h('div', {},
    h('h2', {}, 'Pingora routes'),
    h('p', { class: 'note' }, 'Counters are per node since its agent started, summed across nodes. Rates compare the last two polls.'),
    failed.length ? h('p', { class: 'warn' }, 'Metrics missing from: ' + failed.map(([k, v]) => k + ' (' + v.error + ')').join(', ')) : null,
    table(['Host', 'Path', 'Match', 'Service', 'Blue/Green', 'Requests', 'req/s', '2xx · 4xx · 5xx', 'Avg / max'],
      d.routes.map((r) => {
        const st = stats[routeKey(r)];
        return tr([
          h('code', {}, r.host), h('code', {}, r.path), r.match_type,
          link(r.service_name, () => openService(r.service_name)),
          weights(r),
          st ? st.requests.toLocaleString() : '-',
          st && st.rps != null ? st.rps.toFixed(2) : '-',
          st ? h('span', {}, st.s2 + ' · ' + st.s4 + ' · ', h('span', { class: st.s5 ? 'err' : '' }, String(st.s5))) : '-',
          st && st.requests ? st.avg.toFixed(0) + ' / ' + st.max + ' ms' : '-',
        ]);
      }), 'No routes.'));
}

function deploymentRows(list) {
  return list.map((x) => tr([
    '#' + x.id,
    link(x.service_name, () => openService(x.service_name)),
    [x.strategy, ' → ', slotBadge(x.target_slot)],
    String(x.generation),
    badge(x.status),
    h('span', {}, x.from_image ? [img(x.from_image), ' → '] : null, img(x.to_image)),
    when(x.created_at),
    x.finished_at ? between(x.created_at, x.finished_at) : 'running',
    [x.failure_reason || '', x.has_log_tail ? [' ', btn('Log', () => openTail('deployment', x.id, `Deployment #${x.id} ${x.service_name}`), 'sm')] : null],
  ]));
}

function deployments() {
  return h('div', {}, h('h2', {}, 'Deployments'),
    table(['ID', 'Service', 'Strategy', 'Gen', 'Status', 'Image', 'Started', 'Took', 'Failure'], deploymentRows(S.data.deployments || []), 'No deployments yet.'));
}

function cron() {
  const d = S.data;
  const lastRun = new Map();
  for (const r of d.cron_runs || []) if (!lastRun.has(r.cron_job_name)) lastRun.set(r.cron_job_name, r);
  return h('div', {},
    h('h2', {}, 'Cron jobs'),
    table(['Job', 'Schedule', 'Image', 'Policy', 'Limits', 'Last scheduled', 'Last run', ''],
      (d.cron_jobs || []).map((j) => {
        const r = lastRun.get(j.name);
        return tr([
          h('strong', {}, j.name),
          [h('code', {}, j.schedule), ' ', h('span', { class: 'dim' }, j.timezone)],
          img(j.image),
          j.concurrency_policy + ' · missed ' + j.missed_policy.replace('_', ' '),
          j.memory_mb + ' MiB · max ' + dur(j.max_runtime_seconds),
          j.suspended ? badge('draining', 'suspended') : when(j.last_scheduled_at),
          r ? [badge(r.status), ' ', when(r.started_at)] : '-',
          btn('Run now', () => runCron(j.name), 'sm'),
        ]);
      }), 'No cron jobs.'),
    h('h2', {}, 'Recent runs'),
    table(['Run', 'Job', 'Status', 'Node', 'Exit', 'Scheduled', 'Took', ''],
      (d.cron_runs || []).map((r) => tr([
        '#' + r.id, r.cron_job_name, badge(r.status), r.node_id,
        r.exit_code != null ? String(r.exit_code) : '-',
        when(r.scheduled_at),
        r.finished_at ? between(r.started_at, r.finished_at) : 'running',
        r.has_log_tail ? btn('Log', () => openTail('cron_run', r.id, `Cron run #${r.id} ${r.cron_job_name}`), 'sm') : null,
      ])), 'No runs yet.'));
}

function secretRefRows(owner, refs, digest, live, ownerLink) {
  return refs.map((ref, idx) => tr([
    idx === 0 ? ownerLink : '',
    h('code', {}, ref.env),
    h('code', {}, ref.secret_id),
    ref.json_key ? h('code', {}, ref.json_key) : '-',
    idx === 0 ? h('code', { title: digest || '' }, short(digest, 12)) : '',
    idx === 0 && live ? (() => {
      const inSync = live.filter((i) => i.secrets_digest === digest).length;
      return h('span', { class: inSync < live.length ? 'warn' : '' }, inSync + '/' + live.length);
    })() : '',
  ]));
}

function secrets(m) {
  const d = S.data;
  const svcRows = d.services.filter((x) => x.secret_refs.length).flatMap((x) =>
    secretRefRows(x.name, x.secret_refs, x.secrets_digest, m.byService.get(x.name) || [],
      h('span', {}, link(x.name, () => openService(x.name)), ' ', btn('Sync', () => syncSecrets(x.name), 'sm'))));
  const cronRows = (d.cron_jobs || []).filter((j) => j.secret_refs.length).flatMap((j) =>
    secretRefRows(j.name, j.secret_refs, '', null, h('strong', {}, j.name)));
  return h('div', {},
    h('div', { class: 'row between' }, h('h2', {}, 'Secrets'), btn('Sync all from Secrets Manager', () => syncSecrets(null))),
    h('p', { class: 'note' }, 'Secret values stay in AWS Secrets Manager and container memory. This page shows references and version digests only. A digest change triggers a rolling update.'),
    table(['Service', 'Env var', 'Secret ID', 'JSON key', 'Version digest', 'Instances in sync'], svcRows, 'No services use secrets.'),
    h('h2', {}, 'Cron job secrets'),
    table(['Job', 'Env var', 'Secret ID', 'JSON key', '', ''], cronRows, 'No cron jobs use secrets.'));
}

function eventsTable(list) {
  return table(['When', 'Kind', 'Service', 'Node', 'Message'],
    list.map((e) => tr([
      when(e.created_at),
      h('span', { class: 'kind k-' + e.kind.split('.')[0] }, e.kind),
      e.service_name ? link(e.service_name, () => openService(e.service_name)) : '-',
      e.node_id || '-',
      h('span', { title: JSON.stringify(e.metadata) }, e.message),
    ])), 'No events.');
}

function events() {
  const q = S.filter.toLowerCase();
  const list = (S.data.events || []).filter((e) => !q || [e.kind, e.service_name, e.node_id, e.message].some((x) => x && x.toLowerCase().includes(q)));
  return h('div', {},
    h('div', { class: 'row between' }, h('h2', {}, 'Events'),
      h('input', { id: 'evfilter', class: 'filter', placeholder: 'Filter kind, service, node, message', value: S.filter, oninput: (e) => { S.filter = e.target.value; render(); } })),
    eventsTable(list));
}

// ---------- drawer (details) ----------
function showDrawer(fn) {
  S.drawerRender = () => {
    if (!S.data) return;
    const el = $('drawer');
    const top = el.scrollTop;
    const content = fn(model());
    if (!content) return closeDrawer();
    el.hidden = false;
    el.replaceChildren(h('button', { class: 'x', title: 'Close', onclick: closeDrawer }, '×'), content);
    el.scrollTop = top;
  };
  S.drawerRender();
  $('drawer').scrollTop = 0;
}
function closeDrawer() { S.drawerRender = null; $('drawer').hidden = true; }

function facts(pairs) {
  return h('dl', { class: 'facts' }, pairs.filter(([, v]) => v != null && v !== '').map(([k, v]) => [h('dt', {}, k), h('dd', {}, v)]));
}

function openService(name) { showDrawer((m) => serviceDetail(name, m)); }
function serviceDetail(name, m) {
  const d = S.data;
  const x = m.svc.get(name);
  if (!x) return null;
  const hl = m.health(name);
  const dependents = d.services.filter((o) => o.depends_on.includes(name)).map((o) => o.name);
  const deps = (d.deployments || []).filter((dep) => dep.service_name === name).slice(0, 8);
  const evs = (d.events || []).filter((e) => e.service_name === name).slice(0, 10);
  const ended = (d.recent_instances || []).filter((i) => i.service_name === name).slice(0, 6);
  const linkList = (names) => names.length ? names.map((n, i) => [i ? ', ' : '', link(n, () => openService(n))]) : '-';
  return h('div', {},
    h('h2', {}, name, ' ', badge(hl.state)),
    facts([
      ['Healthy', hl.healthy.length + ' of ' + x.replicas + ' (' + hl.current.length + ' on current config)'],
      ['Image', h('code', { class: 'wrap' }, x.image)],
      ['Previous image', x.previous_image ? h('code', { class: 'wrap' }, x.previous_image) : null],
      ['Strategy', [x.strategy, x.strategy === 'blue-green' ? [' · active ', slotBadge(x.active_slot)] : null]],
      ['Generation', String(x.desired_generation) + ' · config ' + short(x.config_hash, 12)],
      ['Port / health', x.container_port ? ':' + x.container_port + ' ' + (x.health_path || '(tcp)') : 'no port (worker)'],
      ['Resources', x.memory_mb + ' MiB · cpu weight ' + x.cpu_weight + (x.scratch_mb ? ' · scratch ' + x.scratch_mb + ' MiB' : '')],
      ['Rollout', 'drain ' + x.drain_seconds + 's · timeout ' + x.deploy_timeout_seconds + 's' + (x.spread_across_nodes ? ' · spread' : '')],
      ['IAM role', x.iam_role_arn ? h('code', { class: 'wrap' }, x.iam_role_arn) : null],
      ['Command', x.command.length ? h('code', { class: 'wrap' }, x.command.join(' ')) : null],
      ['Env keys', x.env_keys.length ? x.env_keys.join(', ') : null],
      ['Secrets', x.secret_refs.length ? [x.secret_refs.map((r) => r.env).join(', '), ' · digest ', h('code', {}, short(x.secrets_digest, 12)), ' ', btn('Sync', () => syncSecrets(name), 'sm')] : null],
      ['Depends on', linkList(x.depends_on)],
      ['Used by', linkList(dependents)],
    ]),
    h('h3', {}, 'Routes'),
    table(['Host', 'Path', 'Match', 'Blue/Green'], (m.routesBy.get(name) || []).map((r) => tr([h('code', {}, r.host), h('code', {}, r.path), r.match_type, weights(r)])), 'No public routes.'),
    h('h3', {}, 'Instances'),
    table(['Node', 'Slot', 'Gen', 'Status', 'Port', 'Started', ''], hl.live.map((i) => tr([i.node_id, slotBadge(i.slot), String(i.generation), badge(i.status), i.host_port ? ':' + i.host_port : '-', when(i.started_at), btn('Logs', () => openLogs(i), 'sm')])), 'No live instances.'),
    ended.length ? [h('h3', {}, 'Recently ended'), table(['Node', 'Slot', 'Gen', 'Status', 'Exit', 'Ended', ''], ended.map((i) => tr([i.node_id, slotBadge(i.slot), String(i.generation), badge(i.status), (i.exit_reason || '-') + (i.exit_code != null ? ' (' + i.exit_code + ')' : ''), when(i.updated_at), btn('Logs', () => openLogs(i), 'sm')])))] : null,
    h('h3', {}, 'Deployments'),
    table(['ID', 'Strategy', 'Gen', 'Status', 'Image', 'Started', 'Took', 'Failure'], deploymentRows(deps).map((row) => { row.removeChild(row.children[1]); return row; }), 'No deployments.'),
    h('h3', {}, 'Events'),
    evs.length ? h('ul', { class: 'evlist' }, evs.map((e) => h('li', {}, h('span', { class: 'dim' }, ago(e.created_at) + ' '), h('span', { class: 'kind k-' + e.kind.split('.')[0] }, e.kind), ' ', e.message))) : h('p', { class: 'empty' }, 'No events.'),
  );
}

function openInstance(id) {
  showDrawer((m) => {
    const i = S.data.instances.find((x) => x.id === id);
    if (!i) return null;
    return h('div', {},
      h('h2', {}, i.service_name, ' ', badge(i.status)),
      facts([
        ['Instance', h('code', { class: 'wrap' }, i.id)],
        ['Node', i.node_id], ['Slot', slotBadge(i.slot)], ['Generation', String(i.generation)],
        ['Host port', i.host_port ? ':' + i.host_port : '-'],
        ['Image', h('code', { class: 'wrap' }, i.image)],
        ['Config', short(i.config_hash, 12) + (m.svc.get(i.service_name) && m.svc.get(i.service_name).config_hash !== i.config_hash ? ' (outdated)' : ' (current)')],
        ['Started', when(i.started_at)],
        ['Draining since', i.drain_started_at ? when(i.drain_started_at) : null],
      ]),
      h('div', { class: 'row' }, btn('Logs', () => openLogs(i), 'primary'), btn('Service', () => openService(i.service_name))));
  });
}

function openNode(id) {
  showDrawer((m) => {
    const n = S.data.nodes.find((x) => x.id === id);
    if (!n) return null;
    const live = S.data.instances.filter((i) => i.node_id === id);
    return h('div', {}, h('h2', {}, 'Node ' + id), nodeCard(n, m),
      h('h3', {}, 'Instances on this node'),
      table(['Service', 'Slot', 'Status', 'Port', ''], live.map((i) => tr([link(i.service_name, () => openService(i.service_name)), slotBadge(i.slot), badge(i.status), i.host_port ? ':' + i.host_port : '-', btn('Logs', () => openLogs(i), 'sm')])), 'None.'));
  });
}

// ---------- modal: log viewer ----------
function showModal(title, controls, body, onClose) {
  const el = $('modal');
  S.modalClose = onClose;
  el.hidden = false;
  el.replaceChildren(h('div', { class: 'modal-box' },
    h('div', { class: 'modal-head' }, h('strong', {}, title), h('div', { class: 'row' }, controls, btn('Close', closeModal, 'ghost'))),
    body));
}
function closeModal() {
  if (S.modalClose) S.modalClose();
  S.modalClose = null;
  $('modal').hidden = true;
  $('modal').replaceChildren();
}

function logPane() {
  const pre = h('pre', { class: 'logs' });
  pre.add = (text) => {
    const atBottom = pre.scrollHeight - pre.scrollTop - pre.clientHeight < 40;
    pre.append(stripAnsi(text));
    if (pre.childNodes.length > 2000) pre.textContent = pre.textContent.slice(-1_000_000);
    if (atBottom) pre.scrollTop = pre.scrollHeight;
  };
  return pre;
}

async function streamInto(pre, status, path, signal, following) {
  pre.textContent = '';
  status.textContent = 'loading…';
  try {
    const res = await api(path, { signal });
    status.textContent = following ? 'following live' : '';
    const reader = res.body.getReader();
    const dec = new TextDecoder();
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      pre.add(dec.decode(value, { stream: true }));
    }
    if (!pre.textContent) pre.textContent = '(no output)';
    status.textContent = following ? 'stream ended' : '';
  } catch (e) {
    if (e.name !== 'AbortError') status.textContent = 'error: ' + e.message;
  }
}

function openLogs(inst) {
  const live = ['starting', 'healthy', 'draining'].includes(inst.status);
  const pre = logPane();
  const status = h('span', { class: 'dim' });
  const tailSel = h('select', {}, [100, 300, 1000, 5000].map((n) => h('option', { value: n, selected: n === 300 }, 'last ' + n)));
  const followCb = h('input', { type: 'checkbox', checked: live, disabled: !live });
  let ctrl;
  const start = () => {
    if (ctrl) ctrl.abort();
    ctrl = new AbortController();
    const follow = followCb.checked;
    streamInto(pre, status, `/v1/ui/instances/${encodeURIComponent(inst.id)}/logs?tail=${tailSel.value}&follow=${follow}`, ctrl.signal, follow);
  };
  tailSel.addEventListener('change', start);
  followCb.addEventListener('change', start);
  const wrapCb = h('input', { type: 'checkbox', onchange: () => pre.classList.toggle('wrap', wrapCb.checked) });
  showModal(`${inst.service_name} · ${inst.node_id} · ${inst.slot} g${inst.generation}`,
    [status, tailSel, h('label', {}, followCb, ' follow'), h('label', {}, wrapCb, ' wrap')],
    pre, () => ctrl && ctrl.abort());
  start();
}

function openTail(kind, id, title) {
  const pre = logPane();
  const status = h('span', { class: 'dim' });
  const ctrl = new AbortController();
  showModal(title, [status], pre, () => ctrl.abort());
  streamInto(pre, status, `/v1/ui/tails/${kind}/${id}`, ctrl.signal, false);
}

// ---------- actions (bearer-gated on the node, confirmed here) ----------
function toast(msg, bad) {
  const t = h('div', { class: 'toast' + (bad ? ' bad' : '') }, msg);
  document.body.append(t);
  setTimeout(() => t.remove(), 5000);
}

async function runCron(name) {
  if (!confirm(`Run cron job "${name}" now? It starts on ${S.data.served_by}.`)) return;
  try {
    const r = await (await api(`/v1/cron/${encodeURIComponent(name)}/run`, { method: 'POST' })).json();
    toast(r.started ? `Started ${name}` : `${name} did not start (its concurrency policy may forbid it)`, !r.started);
    setTimeout(refresh, 1500);
  } catch (e) { toast('Run failed: ' + e.message, true); }
}

async function syncSecrets(service) {
  const what = service ? `secrets for ${service}` : 'secrets for all services';
  if (!confirm(`Check AWS Secrets Manager for new versions of ${what}? Changed secrets trigger a rolling update.`)) return;
  try {
    const q = service ? '?service=' + encodeURIComponent(service) : '';
    const r = await (await api('/v1/secrets/sync' + q, { method: 'POST' })).json();
    const updated = r.updated_services || [];
    toast(updated.length ? 'Rolling: ' + updated.join(', ') : 'No secret versions changed');
    setTimeout(refresh, 1500);
  } catch (e) { toast('Sync failed: ' + e.message, true); }
}

// ---------- topology ----------
// Columns: Cloudflare Tunnel -> Pingora on each node -> routes -> services -> instances (grouped by node).
// depends_on links are drawn between services. Clicking a box highlights everything it connects to.
const COLS = [20, 200, 400, 720, 980];
const BOX_W = [150, 160, 210, 190, 200];
const ROW_H = 46;

function topology(m) {
  const d = S.data;
  const stats = routeStats();
  const nodes = []; // {id, col, y, label, sub, state, open}
  const edges = []; // {a, b, cls, label}
  const add = (n) => { nodes.push(n); return n; };

  // Instances column (grouped by node) decides overall height.
  let y = 40;
  const instBoxes = new Map();
  const nodeBands = [];
  for (const n of d.nodes) {
    const list = d.instances.filter((i) => i.node_id === n.id).sort((a, b) => a.service_name.localeCompare(b.service_name));
    const top = y;
    y += 26;
    for (const i of list) {
      instBoxes.set(i.id, add({ id: 'i:' + i.id, col: 4, y, label: i.service_name, sub: `${i.slot} g${i.generation}${i.host_port ? ' :' + i.host_port : ''}`, state: i.status, open: () => openInstance(i.id) }));
      y += ROW_H;
    }
    if (!list.length) y += 20;
    nodeBands.push({ n, top, bottom: y });
    y += 14;
  }
  const height = Math.max(y, 40 + Math.max(d.services.length, d.routes.length, d.nodes.length) * (ROW_H + 8)) + 20;

  const spread = (count, i) => {
    const gap = Math.min(ROW_H + 30, (height - 60) / Math.max(1, count));
    const total = gap * (count - 1);
    return Math.max(40, height / 2 - total / 2) + gap * i;
  };

  const tunnel = add({ id: 'cf', col: 0, y: height / 2 - 18, label: 'Cloudflare Tunnel', sub: 'cloudflared', state: 'edge' });
  const edgeBoxes = d.nodes.map((n, idx) => {
    const age = m.nodeAge(n);
    const st = n.status !== 'ready' ? n.status : age > 15 ? 'degraded' : 'healthy';
    const b = add({ id: 'n:' + n.id, col: 1, y: spread(d.nodes.length, idx), label: 'Pingora · ' + n.id, sub: n.az + (d.leader === n.id ? ' · leader' : ''), state: st, open: () => openNode(n.id) });
    edges.push({ a: tunnel, b, cls: 'e-edge' });
    return b;
  });
  const svcBoxes = new Map();
  // Order services by their first route so edges cross less.
  const svcOrder = [...d.services].sort((a, b) => {
    const ra = d.routes.findIndex((r) => r.service_name === a.name);
    const rb = d.routes.findIndex((r) => r.service_name === b.name);
    return (ra < 0 ? 1e9 : ra) - (rb < 0 ? 1e9 : rb) || a.name.localeCompare(b.name);
  });
  svcOrder.forEach((x, idx) => {
    const hl = m.health(x.name);
    svcBoxes.set(x.name, add({ id: 's:' + x.name, col: 3, y: spread(svcOrder.length, idx), label: x.name, sub: `${hl.healthy.length}/${x.replicas} healthy${x.strategy === 'blue-green' ? ' · ' + x.active_slot : ''}`, state: hl.state, open: () => openService(x.name) }));
  });
  d.routes.forEach((r, idx) => {
    const st = stats[routeKey(r)];
    const sub = st ? `${st.requests.toLocaleString()} req${st.s5 ? ' · ' + st.s5 + ' 5xx' : ''}` : r.match_type;
    const rb = add({ id: 'r:' + r.id, col: 2, y: spread(d.routes.length, idx), label: r.host + r.path, sub, state: st && st.errRate > 0.05 ? 'degraded' : 'route', open: () => go('routes') });
    for (const e of edgeBoxes) edges.push({ a: e, b: rb, cls: 'e-edge faint' });
    const sb = svcBoxes.get(r.service_name);
    if (sb) edges.push({ a: rb, b: sb, cls: 'e-route', label: r.green_weight ? `${r.blue_weight}/${r.green_weight}` : null });
  });
  for (const i of d.instances) {
    const sb = svcBoxes.get(i.service_name);
    const ib = instBoxes.get(i.id);
    if (sb && ib) edges.push({ a: sb, b: ib, cls: 'e-inst slot-' + i.slot + (i.status !== 'healthy' ? ' dashed' : '') });
  }
  const depEdges = [];
  for (const x of d.services) for (const dep of x.depends_on) {
    const a = svcBoxes.get(x.name), b = svcBoxes.get(dep);
    if (a && b) depEdges.push({ a, b });
  }

  // Selection: highlight the selected box and its neighbours.
  const sel = S.topoSel;
  const related = new Set();
  if (sel) {
    related.add(sel);
    let changed = true;
    // Walk edges both ways once from the selection, plus its full path to the tunnel/instances.
    const adj = (dir) => {
      for (const e of edges) {
        if (dir > 0 && related.has(e.a.id) && e.a.col >= colOf(sel)) { if (!related.has(e.b.id)) { related.add(e.b.id); changed = true; } }
        if (dir < 0 && related.has(e.b.id) && e.b.col <= colOf(sel)) { if (!related.has(e.a.id)) { related.add(e.a.id); changed = true; } }
      }
    };
    const colOf = (id) => (nodes.find((n) => n.id === id) || { col: 0 }).col;
    while (changed) { changed = false; adj(1); adj(-1); }
    for (const e of depEdges) if (e.a.id === sel || e.b.id === sel) { related.add(e.a.id); related.add(e.b.id); }
  }
  const dim = (id) => sel && !related.has(id);

  const width = COLS[4] + BOX_W[4] + 30;
  const svg = s('svg', { class: 'topo', width, height, viewBox: `0 0 ${width} ${height}`, onclick: (e) => { if (e.target === svg) { S.topoSel = null; render(); } } });
  svg.append(s('defs', {}, s('marker', { id: 'arrow', viewBox: '0 0 10 10', refX: 9, refY: 5, markerWidth: 7, markerHeight: 7, orient: 'auto-start-reverse' }, s('path', { d: 'M0,0 L10,5 L0,10 z', class: 'arrowhead' }))));
  for (const b of nodeBands) {
    svg.append(s('rect', { x: COLS[4] - 10, y: b.top, width: BOX_W[4] + 20, height: b.bottom - b.top, rx: 8, class: 'band' }),
      s('text', { x: COLS[4] - 2, y: b.top + 17, class: 'band-l' }, 'node ' + b.n.id + ' · ' + b.n.az));
  }
  ['Ingress', 'Edge proxy', 'Routes', 'Services', 'Instances by node'].forEach((t, i) => svg.append(s('text', { x: COLS[i], y: 22, class: 'colhead' }, t)));
  const anchor = (n, side) => ({ x: COLS[n.col] + (side === 'r' ? BOX_W[n.col] : 0), y: n.y + 18 });
  for (const e of edges) {
    const p = anchor(e.a, 'r'), q = anchor(e.b, 'l');
    const mx = (p.x + q.x) / 2;
    const isDim = sel && !(related.has(e.a.id) && related.has(e.b.id));
    svg.append(s('path', { d: `M${p.x},${p.y} C${mx},${p.y} ${mx},${q.y} ${q.x},${q.y}`, class: 'edge ' + e.cls + (isDim ? ' dim' : '') }));
    if (e.label) svg.append(s('text', { x: mx, y: (p.y + q.y) / 2 - 4, class: 'elabel' + (isDim ? ' dim' : '') }, e.label));
  }
  for (const e of depEdges) {
    // Loop out to the left of the services column, clear of the instance edges on the right.
    const x = COLS[3];
    const ya = e.a.y + 26, yb = e.b.y + 10;
    const bulge = -(28 + Math.min(60, Math.abs(ya - yb) / 5));
    const isDim = sel && !(related.has(e.a.id) && related.has(e.b.id));
    svg.append(s('path', { d: `M${x},${ya} C${x + bulge},${ya} ${x + bulge},${yb} ${x},${yb}`, class: 'edge e-dep' + (isDim ? ' dim' : ''), 'marker-end': 'url(#arrow)' }, s('title', {}, `${e.a.label} depends on ${e.b.label}`)));
  }
  for (const n of nodes) {
    const g = s('g', { class: 'box st-' + n.state + (dim(n.id) ? ' dim' : '') + (sel === n.id ? ' sel' : ''), transform: `translate(${COLS[n.col]},${n.y})`, tabindex: 0, role: 'button',
      onclick: (e) => { e.stopPropagation(); S.topoSel = S.topoSel === n.id ? null : n.id; render(); },
      ondblclick: () => n.open && n.open(),
      onkeydown: (e) => { if (e.key === 'Enter' && n.open) n.open(); } },
    s('rect', { width: BOX_W[n.col], height: 36, rx: 6 }),
    s('circle', { cx: 11, cy: 18, r: 4, class: 'dot' }),
    s('text', { x: 21, y: 15, class: 'bl' }, clip(n.label, BOX_W[n.col])),
    s('text', { x: 21, y: 29, class: 'bs' }, clip(n.sub || '', BOX_W[n.col])),
    s('title', {}, n.label + (n.sub ? '\n' + n.sub : '') + (n.open ? '\nDouble-click or Enter for details' : '')));
    svg.append(g);
  }
  const legend = h('div', { class: 'legend' },
    [['healthy', 'healthy'], ['starting', 'starting'], ['degraded', 'degraded'], ['failed', 'failed / offline'], ['draining', 'draining']].map(([k, t]) => h('span', {}, h('i', { class: 'dot st-' + k }), t)),
    h('span', {}, h('i', { class: 'ln blue' }), 'blue slot'), h('span', {}, h('i', { class: 'ln green' }), 'green slot'),
    h('span', {}, h('i', { class: 'ln dep' }), 'depends on'));
  return h('div', {},
    h('div', { class: 'row between' }, h('h2', {}, 'Topology'), h('span', { class: 'note' }, 'Click a box to trace its traffic path; double-click for details.')),
    legend,
    h('div', { class: 'topowrap' }, svg));
}

function clip(t, w) {
  const max = Math.floor((w - 28) / 6.6);
  return t.length > max ? t.slice(0, max - 1) + '…' : t;
}

// ---------- boot ----------
function onHash() {
  const v = location.hash.slice(1);
  S.view = TABS.some(([id]) => id === v) ? v : 'overview';
  if (S.view === 'routes' || S.view === 'topology') refreshMetrics().then(render); else render();
  window.scrollTo(0, 0);
}

window.addEventListener('hashchange', onHash);
document.addEventListener('keydown', (e) => {
  if (e.key !== 'Escape') return;
  if (!$('modal').hidden) closeModal(); else if (!$('drawer').hidden) closeDrawer();
});
document.addEventListener('visibilitychange', () => { if (!document.hidden) refresh(); });
document.addEventListener('DOMContentLoaded', () => {
  $('modal').addEventListener('click', (e) => { if (e.target === $('modal')) closeModal(); });
  S.view = (TABS.find(([id]) => id === location.hash.slice(1)) || ['overview'])[0];
  render();
  refresh();
  // Tick relative times every second; poll the node every REFRESH_MS while the tab is visible.
  // Re-renders relative times every second, except while the person is selecting text
  // (to copy an ID or image) or typing, which a re-render would wipe out.
  setInterval(() => {
    if (S.data && !document.hidden && !S.paused && !document.activeElement.matches('input,select') && !String(getSelection())) render();
  }, 1000);
  setInterval(() => { if (!document.hidden && !S.paused) refresh(); }, REFRESH_MS);
});
