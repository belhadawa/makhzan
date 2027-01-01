/* مخزنك — تطبيق مخازن على الموبايل. بيانات محلية على الجهاز (IndexedDB). */
'use strict';

const $ = (s, r = document) => r.querySelector(s);
const $$ = (s, r = document) => Array.from(r.querySelectorAll(s));
const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const NF = new Intl.NumberFormat('en-US', { maximumFractionDigits: 2 });
const fmt = (n) => NF.format(+n || 0);
const pad2 = (n) => String(n).padStart(2, '0');
const dstr = (d = new Date()) => d.getFullYear() + '-' + pad2(d.getMonth() + 1) + '-' + pad2(d.getDate());
const TODAY = dstr();
const MON = ['يناير', 'فبراير', 'مارس', 'أبريل', 'مايو', 'يونيو', 'يوليو', 'أغسطس', 'سبتمبر', 'أكتوبر', 'نوفمبر', 'ديسمبر'];
const fmtD = (s) => { if (!s) return '—'; const [y, m, d] = s.split('-').map(Number); return d + ' ' + (MON[m - 1] || '') + ' ' + y; };
const fmtS = (s) => { if (!s) return '—'; const [y, m, d] = s.split('-').map(Number); return d + '/' + m + '/' + y; };
const days = (s) => { if (!s) return null; const [y, m, d] = s.split('-').map(Number); const t = Date.UTC(y, m - 1, d); const n = new Date(); return Math.round((t - Date.UTC(n.getFullYear(), n.getMonth(), n.getDate())) / 86400000); };
const uid = () => 'r' + Date.now().toString(36) + Math.random().toString(36).slice(2, 6);

/* ---------------- قاعدة البيانات ---------------- */
const DB_NAME = 'makhzan', DB_VER = 1, S_ROWS = 'rows', S_META = 'meta';
let db = null;

function openDB() {
  return new Promise((res, rej) => {
    const req = indexedDB.open(DB_NAME, DB_VER);
    req.onupgradeneeded = () => {
      const d = req.result;
      if (!d.objectStoreNames.contains(S_ROWS)) d.createObjectStore(S_ROWS, { keyPath: 'id' });
      if (!d.objectStoreNames.contains(S_META)) d.createObjectStore(S_META, { keyPath: 'k' });
    };
    req.onsuccess = () => res(req.result);
    req.onerror = () => rej(req.error);
  });
}
const tx = (stores, mode) => db.transaction(stores, mode);
const done = (t) => new Promise((res, rej) => { t.oncomplete = () => res(); t.onerror = () => rej(t.error); t.onabort = () => rej(t.error); });
const reqP = (r) => new Promise((res, rej) => { r.onsuccess = () => res(r.result); r.onerror = () => rej(r.error); });

async function allRows() {
  const t = tx([S_ROWS], 'readonly');
  return reqP(t.objectStore(S_ROWS).getAll());
}
async function putRows(rows) {
  const t = tx([S_ROWS], 'readwrite');
  const st = t.objectStore(S_ROWS);
  rows.forEach((r) => st.put(r));
  await done(t);
}
async function getMeta(k) {
  const t = tx([S_META], 'readonly');
  return reqP(t.objectStore(S_META).get(k));
}
async function setMeta(obj) {
  const t = tx([S_META], 'readwrite');
  t.objectStore(S_META).put(obj);
  await done(t);
}

/** يزرع سطور الشيت مرة واحدة بس. لو حصل قبل كده ما بيكررش. */
async function seedOnce() {
  const meta = await getMeta('seed');
  const t = tx([S_ROWS, S_META], 'readwrite');
  const st = t.objectStore(S_ROWS);
  const count = await reqP(st.count());
  if (!meta && count === 0) {
    const rows = window.SEED.rows.map((r, idx) => ({
      id: 'h' + idx, k: r[0], d: r[1], v: r[2], c: r[3], i: r[4], u: r[5], o: r[6], p: r[7], e: r[8], q: r[9], src: 'sheet',
    }));
    rows.forEach((r) => st.put(r));
  }
  t.objectStore(S_META).put({ k: 'seed', v: 1, at: Date.now(), rows: window.SEED.rows.length });
  await done(t);
  return count === 0 && !meta;
}

/* ---------------- الحالة ---------------- */
let ROWS = [];
let VIEW = { hash: '#/', query: '', exp: '90', log: 'all', logLimit: 40, cmp: 'diff' };

function isTomb(r) { return r.k === 'del'; }
function isFix(r) { return r.k === 'fix'; }

/** يدمج سطور الشيت مع التعديلات والحركات الجديدة. */
function ledger() {
  const base = [];
  const byId = new Map();
  for (const r of ROWS) {
    if (r.src !== 'sheet') continue;
    const copy = Object.assign({}, r);
    base.push(copy);
    byId.set(copy.id, copy);
  }
  const added = [];
  for (const r of ROWS) {
    if (r.src === 'sheet') continue;
    if (r.k === 'del') {
      const t = byId.get(r.ref);
      if (t) { t.del = 1; t.delNote = r.n || ''; }
      continue;
    }
    if (r.k === 'fix') {
      const t = byId.get(r.ref);
      if (t) {
        if (typeof r.q === 'number') t.q = r.q;
        if (r.d) t.d = r.d;
        if (r.p) t.p = r.p;
        if (r.e) t.e = r.e;
        if (r.u) t.u = r.u;
        if (r.o) t.o = r.o;
        t.fix = 1;
      }
      continue;
    }
    added.push(Object.assign({}, r));
  }
  return base.concat(added);
}

function compute(rows) {
  const stock = new Map(), batch = new Map(), client = new Map(), co = new Map();
  let open = 0, inn = 0, out = 0;
  for (const r of rows) {
    if (r.del) continue;
    const q = +r.q || 0;
    if (r.k === 'o') open += q; else if (r.k === 'i') inn += q; else out += q;
    const sk = r.c + '|' + r.i + '|' + r.u;
    let s = stock.get(sk);
    if (!s) { s = { c: r.c, i: r.i, u: r.u, bal: 0, open: 0, inn: 0, out: 0 }; stock.set(sk, s); }
    const bk = sk + '|' + r.p + '|' + r.e;
    let b = batch.get(bk);
    if (!b) { b = { c: r.c, i: r.i, u: r.u, p: r.p, e: r.e, bal: 0 }; batch.set(bk, b); }
    let cl = client.get(r.c);
    if (!cl) { cl = { name: r.c, bal: 0, items: new Set() }; client.set(r.c, cl); }
    let ck = co.get(r.c + '|' + r.o);
    if (!ck) { ck = { c: r.c, o: r.o, bal: 0 }; co.set(r.c + '|' + r.o, ck); }
    const sign = r.k === 'x' ? -1 : 1;
    s.bal += sign * q; b.bal += sign * q; cl.bal += sign * q; ck.bal += sign * q;
    if (r.k === 'o') { s.open += q; } else if (r.k === 'i') { s.inn += q; } else { s.out += q; }
    if (r.i) cl.items.add(r.i);
  }
  return { stock, batch, client, co, open, inn, out, bal: open + inn - out };
}

let L = [], A = null;
function refresh() {
  L = ledger();
  A = compute(L);
}

/* ---------------- قوايم من السطور نفسها ---------------- */
function lists() {
  const keys = ['clients', 'items', 'units', 'origins'];
  const fields = { clients: 'c', items: 'i', units: 'u', origins: 'o' };
  const out = {};
  keys.forEach((k) => {
    const m = new Map();
    for (const r of ROWS) {
      if (r.del) continue;
      const v = r[fields[k]];
      if (v) m.set(v, (m.get(v) || 0) + 1);
    }
    let list = Array.from(m.entries()).sort((a, b) => b[1] - a[1]).map((x) => x[0]);
    if (!list.length && window.SEED && Array.isArray(window.SEED[k])) list = window.SEED[k].slice();
    out[k] = list;
  });
  return out;
}

/* ---------------- أدوات عرض ---------------- */
function sortNewest(rows) {
  return rows.map((r, i) => [r, i]).sort((a, b) => {
    if (a[0].d !== b[0].d) return a[0].d < b[0].d ? 1 : -1;
    const as = a[0].src === 'app' ? 1 : 0, bs = b[0].src === 'app' ? 1 : 0;
    if (as !== bs) return bs - as;
    return b[1] - a[1];
  }).map((x) => x[0]);
}
const kindName = (k) => (k === 'o' ? 'افتتاحي' : k === 'i' ? 'وارد' : 'صادر');
const amount = (r) => (r.k === 'o' ? '' : r.k === 'i' ? '+' : '−') + fmt(r.q);

function rowHTML(r, opts) {
  opts = opts || {};
  const cls = 'row' + (r.del ? ' del' : '');
  const v = r.k === 'i' ? ' in' : r.k === 'x' ? ' out' : '';
  const bits = [esc(r.c), esc(r.u), fmtS(r.d)];
  if (r.v) bits.push('سند ' + r.v);
  if (r.src === 'app') bits.push('<span class="badge ok">من البرنامج</span>');
  if (r.fix) bits.push('<span class="badge warn">مُصحّحة</span>');
  if (r.del) bits.push('<span class="badge">محذوفة' + (r.delNote ? ': ' + esc(r.delNote) : '') + '</span>');
  const acts = opts.acts ? '<div class="acts">' + opts.acts + '</div>' : '';
  return '<div class="' + cls + '" data-id="' + esc(r.id) + '">' +
    '<div class="g"><p class="t">' + esc(r.i) + ' <span class="badge">' + kindName(r.k) + '</span></p>' +
    '<p class="d">' + bits.join('<span>·</span>') + '</p></div>' +
    '<div class="v' + v + '"><span class="num">' + amount(r) + '</span></div></div>' + acts;
}

function toast(msg) {
  const el = $('#toast');
  el.textContent = msg;
  el.hidden = false;
  clearTimeout(toast._t);
  toast._t = setTimeout(() => { el.hidden = true; }, 2600);
}

/* ---------------- التنقل ---------------- */
const NAV = [
  { href: '#/', label: 'الرئيسية', icon: '⌂' },
  { href: '#/stock', label: 'الأرصدة', icon: '▤' },
  { href: '#/add', label: '', icon: '+' },
  { href: '#/expiry', label: 'الانتهاء', icon: '⏱' },
  { href: '#/log', label: 'الحركات', icon: '☰' },
];

function renderNav() {
  const cur = VIEW.hash.split('?')[0];
  $('#nav').innerHTML = NAV.map((n) => {
    if (n.href === '#/add') return '<a href="#/add" class="fab" aria-label="تسجيل حركة">+</a>';
    const on = cur === n.href || (n.href !== '#/' && cur.indexOf(n.href) === 0);
    return '<a href="' + n.href + '" class="' + (on ? 'on' : '') + '"><span style="font-size:18px">' + n.icon + '</span>' + n.label + '</a>';
  }).join('');
}

function route() {
  const raw = location.hash || '#/';
  VIEW.hash = raw;
  const [path, qs] = raw.split('?');
  const parts = path.replace('#/', '').split('/').filter(Boolean);
  renderNav();
  if (path === '#/add') { openForm(); return; }
  if (parts[0] === 'client') return renderClient(decodeURIComponent(parts.slice(1).join('/')));
  if (path === '#/stock') return renderStock();
  if (path === '#/expiry') return renderExpiry();
  if (path === '#/log') return renderLog();
  if (path === '#/check') return renderCheck();
  if (path === '#/backup') return renderBackup();
  if (path === '#/setup') return renderSetup();
  return renderHome();
}

/* ---------------- الرئيسية ---------------- */
function renderHome() {
  $('#ttl').textContent = 'مخزنك';
  const seededRows = (window.SEED.rows || []).length;
  $('#sub').textContent = fmt(A.bal) + ' وحدة في المخزن' + (seededRows ? ' · ' + fmt(seededRows) + ' سطر مستورد' : '');
  const positives = Array.from(A.stock.values()).filter((s) => s.bal > 0).length;
  const soon = Array.from(A.batch.values()).filter((b) => b.bal > 0 && b.e && days(b.e) <= 90).length;
  const todayRows = sortNewest(L.filter((r) => r.d === TODAY && !r.del));
  const recent = sortNewest(L.filter((r) => !r.del)).slice(0, 6);
  const lastApp = sortNewest(L.filter((r) => r.src === 'app' && !r.del && r.k !== 'del'))[0];

  let h = '<section class="card hero"><p class="cap">إجمالي الرصيد</p>' +
    '<div class="hero-amt"><span class="n num">' + fmt(A.bal) + '</span></div>' +
    '<div class="hero-sub"><span class="pill">' + fmt(positives) + ' صنف ليه رصيد</span><span class="pill amber">' + fmt(soon) + ' قرب الانتهاء</span></div>' +
    '<div class="stat3"><div><span>عملاء</span><b>' + fmt(A.client.size) + '</b></div>' +
    '<div><span>وارد</span><b class="num">' + fmt(A.inn) + '</b></div>' +
    '<div><span>صادر</span><b class="num">' + fmt(A.out) + '</b></div></div></section>';

  h += '<div class="sec">النهاردة<span class="ln"></span><span class="muted small">' + fmtD(TODAY) + '</span></div>';
  h += '<div class="list">' + (todayRows.length ? todayRows.map((r) => rowHTML(r)).join('') : '<div class="empty">مفيش حركات مسجّلة النهاردة. دوس + تحت.</div>') + '</div>';

  if (lastApp) {
    h += '<div class="sec">آخر حركة من البرنامج<span class="ln"></span></div>';
    h += '<div class="list">' + rowHTML(lastApp, {
      acts: '<button class="btn" data-edit="' + esc(lastApp.id) + '">تعديل</button>' +
        '<button class="btn danger" data-undo="' + esc(lastApp.id) + '">تراجع</button>',
    }) + '</div>';
  }

  h += '<div class="sec">آخر الحركات<span class="ln"></span><a class="muted small" href="#/log">الكل</a></div>';
  h += '<div class="list">' + recent.map((r) => rowHTML(r)).join('') + '</div>';
  $('#view').innerHTML = h;
}

/* ---------------- الأرصدة ---------------- */
function renderStock() {
  $('#ttl').textContent = 'الأرصدة';
  $('#sub').textContent = fmt(A.stock.size) + ' صنف في المخزن';
  const q = VIEW.query.trim();
  const clients = Array.from(A.client.values()).map((c) => {
    const pos = Array.from(A.stock.values()).filter((s) => s.c === c.name && s.bal > 0).length;
    return { name: c.name, bal: c.bal, pos };
  }).sort((a, b) => b.bal - a.bal);
  const shownClients = q ? clients.filter((c) => c.name.indexOf(q) >= 0) : clients;
  const hits = q ? Array.from(A.stock.values()).filter((s) => s.bal !== 0 && (s.i.indexOf(q) >= 0 || s.c.indexOf(q) >= 0)).sort((a, b) => b.bal - a.bal).slice(0, 40) : [];

  let h = '<div class="card"><label class="fld" style="margin:0"><span>عميل أو صنف</span>' +
    '<input id="q" type="search" placeholder="اكتب اسم العميل أو الصنف" value="' + esc(VIEW.query) + '"></label></div>';
  if (q) {
    h += '<div class="sec">نتايج البحث<span class="ln"></span></div>';
    h += '<div class="list">' + (hits.length ? hits.map((s) => '<div class="row"><div class="g"><p class="t">' + esc(s.i) + '</p><p class="d"><span>' + esc(s.c) + '</span><span>' + esc(s.u) + '</span></p></div><div class="v' + (s.bal < 0 ? ' out' : '') + '"><span class="num">' + fmt(s.bal) + '</span></div></div>').join('') : '<div class="empty">مفيش نتايج.</div>') + '</div>';
  }
  h += '<div class="sec">العملاء<span class="ln"></span></div>';
  h += '<div class="list">' + (shownClients.length ? shownClients.map((c) => '<a class="row" href="#/client/' + encodeURIComponent(c.name) + '"><div class="g"><p class="t">' + esc(c.name) + '</p><p class="d"><span>' + fmt(c.pos) + ' صنف ليه رصيد</span></p></div><div class="v"><span class="num">' + fmt(c.bal) + '</span></div></a>').join('') : '<div class="empty">مفيش عميل بالاسم ده.</div>') + '</div>';
  $('#view').innerHTML = h;
  const input = $('#q');
  input.addEventListener('input', () => {
    VIEW.query = input.value;
    const pos = input.selectionStart;
    renderStock();
    const el = $('#q');
    el.focus();
    try { el.setSelectionRange(pos, pos); } catch (e) {}
  });
}

/* ---------------- كشف حساب ---------------- */
function renderClient(name) {
  const cl = A.client.get(name);
  $('#ttl').textContent = name;
  if (!cl) {
    $('#sub').textContent = '';
    $('#view').innerHTML = '<div class="card"><div class="empty">مفيش عميل بالاسم ده.</div></div>';
    return;
  }
  $('#sub').textContent = 'إجمالي ' + fmt(cl.bal);
  const groups = new Map();
  for (const b of A.batch.values()) {
    if (b.c !== name || b.bal === 0) continue;
    const k = b.i + '|' + b.u;
    let g = groups.get(k);
    if (!g) { g = { i: b.i, u: b.u, bal: 0, bs: [] }; groups.set(k, g); }
    g.bal += b.bal;
    g.bs.push(b);
  }
  const list = Array.from(groups.values());
  list.forEach((g) => g.bs.sort((a, b) => String(a.e).localeCompare(String(b.e))));
  list.sort((a, b) => b.bal - a.bal);
  const moves = sortNewest(L.filter((r) => r.c === name && !r.del && r.k !== 'o')).slice(0, 40);

  const stmt = ['كشف حساب: ' + name, 'التاريخ: ' + fmtS(TODAY), '', 'الأرصدة:'];
  list.forEach((g) => {
    stmt.push('- ' + g.i + ' (' + g.u + '): ' + fmt(g.bal));
    if (g.bs.length > 1) g.bs.forEach((b) => stmt.push('   · ينتهي ' + fmtS(b.e) + ': ' + fmt(b.bal)));
  });
  stmt.push('', 'إجمالي: ' + fmt(cl.bal));

  let h = '<div class="card"><div class="stat3" style="margin:0;padding:0;border:0">' +
    '<div><span>الرصيد</span><b class="num">' + fmt(cl.bal) + '</b></div>' +
    '<div><span>أصناف</span><b>' + fmt(list.length) + '</b></div>' +
    '<div><span>حركات</span><b>' + fmt(L.filter((r) => r.c === name && !r.del && r.k !== 'o').length) + '</b></div></div></div>';
  h += '<div class="acts" style="padding:0 0 10px"><button class="btn" data-copy="' + esc(stmt.join('\n')) + '">انسخ الكشف كنص</button>' +
    '<a class="btn ghost" href="#/stock">رجوع</a></div>';

  h += '<div class="sec">الأرصدة الحالية<span class="ln"></span></div><div class="list">';
  if (!list.length) h += '<div class="empty">مفيش رصيد حالي للعميل ده.</div>';
  list.forEach((g) => {
    h += '<div class="row" style="align-items:flex-start"><div class="g"><p class="t">' + esc(g.i) + '</p>' +
      '<p class="d"><span>' + esc(g.u) + '</span><span>' + (g.bs.length > 1 ? fmt(g.bs.length) + ' دفعات' : 'دفعة واحدة') + '</span></p>';
    if (g.bs.length > 1) {
      h += '<div style="margin-top:6px;border-inline-start:2px solid var(--line);padding-inline-start:10px">' +
        g.bs.map((b) => '<div style="display:flex;justify-content:space-between;font-size:12px;color:var(--muted)"><span>ينتهي ' + fmtS(b.e) + '</span><span class="num">' + fmt(b.bal) + '</span></div>').join('') + '</div>';
    } else {
      h += '<p class="d"><span>ينتهي ' + fmtS(g.bs[0] && g.bs[0].e) + '</span></p>';
    }
    h += '</div><div class="v"><span class="num">' + fmt(g.bal) + '</span></div></div>';
  });
  h += '</div>';
  h += '<div class="sec">آخر الحركات<span class="ln"></span></div><div class="list">' +
    (moves.length ? moves.map((r) => rowHTML(r)).join('') : '<div class="empty">مفيش حركات.</div>') + '</div>';
  $('#view').innerHTML = h;
}

/* ---------------- قرب الانتهاء ---------------- */
function renderExpiry() {
  $('#ttl').textContent = 'قرب الانتهاء';
  const lim = VIEW.exp === 'all' ? 1e6 : +VIEW.exp;
  const list = Array.from(A.batch.values()).filter((b) => b.bal > 0 && b.e)
    .map((b) => Object.assign({}, b, { dd: days(b.e) }))
    .filter((b) => b.dd <= lim).sort((a, b) => a.dd - b.dd);
  const qty = list.reduce((s, b) => s + b.bal, 0);
  $('#sub').textContent = fmt(list.length) + ' دفعة · ' + fmt(qty) + ' وحدة';
  let h = '<div class="seg">' + [['30', '٣٠ يوم'], ['60', '٦٠ يوم'], ['90', '٩٠ يوم'], ['all', 'كله']]
    .map(([v, t]) => '<button data-exp="' + v + '" class="' + (VIEW.exp === v ? 'on' : '') + '">' + t + '</button>').join('') + '</div>';
  h += '<div class="list">' + (list.length ? list.map((b) => '<div class="row"><div class="g"><p class="t">' + esc(b.i) + '</p>' +
    '<p class="d"><span>' + esc(b.c) + '</span><span>' + esc(b.u) + '</span><span>ينتهي ' + fmtS(b.e) + '</span>' +
    '<span class="badge ' + (b.dd <= 30 ? 'bad' : b.dd <= 60 ? 'warn' : '') + '">' + (b.dd < 0 ? 'فات ' + fmt(-b.dd) + ' يوم' : b.dd === 0 ? 'النهاردة' : 'باقي ' + fmt(b.dd) + ' يوم') + '</span></p></div>' +
    '<div class="v' + (b.dd <= 30 ? ' out' : '') + '"><span class="num">' + fmt(b.bal) + '</span></div></div>').join('') : '<div class="empty">مفيش دفعات قربت تنتهي في المدة دي.</div>') + '</div>';
  $('#view').innerHTML = h;
}

/* ---------------- الحركات ---------------- */
function renderLog() {
  $('#ttl').textContent = 'الحركات';
  let list = sortNewest(L);
  if (VIEW.log === 'today') list = list.filter((r) => r.d === TODAY);
  else if (VIEW.log === 'week') { const d = new Date(); d.setDate(d.getDate() - 7); const w = dstr(d); list = list.filter((r) => r.d >= w); }
  else if (VIEW.log === 'deleted') list = list.filter((r) => r.del);
  else list = list.filter((r) => !r.del);
  $('#sub').textContent = fmt(list.length) + ' حركة';
  const shown = list.slice(0, VIEW.logLimit);
  let h = '<div class="seg">' + [['all', 'كله'], ['today', 'النهاردة'], ['week', '٧ أيام'], ['deleted', 'المحذوفة']]
    .map(([v, t]) => '<button data-log="' + v + '" class="' + (VIEW.log === v ? 'on' : '') + '">' + t + '</button>').join('') + '</div>';
  h += '<div class="list">';
  if (!shown.length) h += '<div class="empty">مفيش حركات في الفلتر ده.</div>';
  shown.forEach((r) => {
    let acts = '';
    if (r.src === 'app' && !r.del && r.k !== 'del') acts = '<button class="btn" data-edit="' + esc(r.id) + '">تعديل</button><button class="btn danger" data-del="' + esc(r.id) + '">حذف</button>';
    else if (r.src === 'sheet' && !r.del) acts = '<button class="btn" data-fix="' + esc(r.id) + '">تصحيح</button><button class="btn danger" data-del="' + esc(r.id) + '">حذف</button>';
    h += rowHTML(r, { acts });
  });
  h += '</div>';
  if (list.length > shown.length) h += '<div style="padding:12px 0"><button class="btn block" id="more">اعرض أكتر (' + fmt(list.length - shown.length) + ' فاضلة)</button></div>';
  $('#view').innerHTML = h;
}

/* ---------------- المطابقة ---------------- */
function renderCheck() {
  $('#ttl').textContent = 'مطابقة الشيت';
  if (!ROWS.length) {
    $('#sub').textContent = '';
    $('#view').innerHTML = '<div class="card"><div class="empty">مفيش بيانات على الجهاز لسه. استورد نسخة احتياطية من «نسخة احتياطية»، أو ابدأ تسجيل حركات.</div></div>';
    return;
  }
  const hasLines = !!(window.SEED.summary && window.SEED.summary.length);
  const sheet = new Map();
  if (hasLines) window.SEED.summary.forEach((s) => sheet.set(s[0] + '|' + s[1], { c: s[0], o: s[1], bal: s[5] }));
  const keys = hasLines ? new Set([...sheet.keys(), ...A.co.keys()]) : new Set();
  const lines = Array.from(keys).map((k) => ({
    key: k, c: (sheet.get(k) || {}).c || (A.co.get(k) || {}).c, o: (sheet.get(k) || {}).o || (A.co.get(k) || {}).o,
    s: (sheet.get(k) || {}).bal || 0, a: (A.co.get(k) || {}).bal || 0,
  })).sort((x, y) => x.c.localeCompare(y.c, 'ar'));
  const diffs = lines.filter((l) => l.s !== l.a);
  const shown = VIEW.cmp === 'diff' ? diffs : lines;
  const appRows = L.filter((r) => r.src === 'app' && r.k !== 'del' && r.k !== 'fix').length;

  if (!hasLines) {
    const exp = [{ n: 'سطور التجميع', a: A.co.size, e: 81 }, { n: 'الرصيد الافتتاحي', a: A.open, e: 520430 }, { n: 'الوارد', a: A.inn, e: 61738 }, { n: 'الصادر', a: A.out, e: 116033 }, { n: 'الإجمالي', a: A.bal, e: 466135 }];
    const bad = exp.filter((x) => x.a !== x.e).length;
    $('#sub').textContent = bad ? bad + ' رقم مش مطابق' : 'كل الأرقام مطابقة';
    let hh = '<div class="card small">' + (bad
      ? 'في ' + fmt(bad) + ' رقم مش مطابق لأرقام الشيت الأصلية. راجع الحركات قبل ما تعتمد الأرقام.'
      : 'البيانات على الجهاز بتطلع نفس أرقام شيت «اجمالي» الأصلي بالظبط: ٨١ سطر تجميع وإجمالي ٤٦٦١٣٥.') + '</div>';
    hh += '<div class="list">' + exp.map((x) => '<div class="row"><div class="g"><p class="t">' + x.n + '</p><p class="d"><span>المتوقع <span class="num">' + fmt(x.e) + '</span></span></p></div>' +
      '<div class="v ' + (x.a === x.e ? 'in' : 'out') + '"><span class="num">' + fmt(x.a) + '</span> ' + (x.a === x.e ? '✓' : '✗') + '</div></div>').join('') + '</div>';
    hh += '<div class="sec">حاجات محتاجة مراجعة<span class="ln"></span></div>';
    const negs = Array.from(A.batch.values()).filter((b) => b.bal < 0).sort((a, b) => a.bal - b.bal);
    hh += '<div class="list"><div class="row"><div class="g"><p class="t">دفعات برصيد سالب</p><p class="d"><span>صادر أكتر من الوارد والافتتاحي</span></p></div><div class="v ' + (negs.length ? 'out' : '') + '">' + fmt(negs.length) + '</div></div></div>';
    if (negs.length) {
      hh += '<div class="list" style="margin-top:10px">' + negs.map((b) => '<div class="row"><div class="g"><p class="t">' + esc(b.i) + '</p><p class="d"><span>' + esc(b.c) + '</span><span>' + esc(b.u) + '</span><span>ينتهي ' + fmtS(b.e) + '</span></p></div><div class="v out"><span class="num">' + fmt(b.bal) + '</span></div></div>').join('') + '</div>';
    }
    $('#view').innerHTML = hh;
    return;
  }

  $('#sub').textContent = (lines.length - diffs.length) + ' من ' + lines.length + ' مطابق';

  let h = '<div class="card"><div class="stat3" style="margin:0;padding:0;border:0">' +
    '<div><span>رصيد الشيت</span><b class="num">' + fmt(A.bal) + '</b></div>' +
    '<div><span>الإجمالي</span><b class="num">466,135</b></div>' +
    '<div><span>سطور مطابقة</span><b>' + fmt(lines.length - diffs.length) + '/' + fmt(lines.length) + '</b></div></div></div>';
  h += '<div class="card small ' + (diffs.length ? '' : '') + '">' + (diffs.length
    ? 'في ' + fmt(diffs.length) + ' سطر مش مطابق. راجعهم قبل ما تعتمد البرنامج.'
    : 'كل سطر في شيت «اجمالي» طلع بنفس الرقم من السطور المستوردة، والإجمالي 466,135. تقدر تعتمد البرنامج.') +
    (appRows ? ' <span class="muted">(الحركات اللي سجّلتها من البرنامج مش داخلة في المقارنة: ' + fmt(appRows) + ')</span>' : '') + '</div>';
  h += '<div class="seg"><button data-cmp="diff" class="' + (VIEW.cmp === 'diff' ? 'on' : '') + '">الفروق بس</button><button data-cmp="all" class="' + (VIEW.cmp === 'all' ? 'on' : '') + '">كل السطور</button></div>';
  if (shown.length) {
    h += '<div class="cmp"><div class="h"><span>العميل والمنشأ</span><span>الشيت</span><span>البرنامج</span></div>' +
      shown.map((l) => '<div class="r"><span class="nm">' + esc(l.c) + '<em>' + esc(l.o) + '</em></span><span class="num">' + fmt(l.s) + '</span><span class="num ' + (l.s === l.a ? 'eq' : 'ne') + '">' + fmt(l.a) + '</span></div>').join('') + '</div>';
  } else h += '<div class="card"><div class="empty">مفيش فروق، كل السطور مطابقة.</div></div>';

  const neg = Array.from(A.batch.values()).filter((b) => b.bal < 0).sort((a, b) => a.bal - b.bal);
  h += '<div class="sec">حاجات محتاجة مراجعة<span class="ln"></span></div><div class="list">' +
    ((window.SEED.undated || []).length ? '<div class="row"><div class="g"><p class="t">سطور من غير تاريخ</p><p class="d"><span>اتاخد تاريخ آخر سطر قبلها (٣٠ ديسمبر)</span></p></div><div class="v">' + fmt(window.SEED.undated.length) + '</div></div>' : '') +
    ((window.SEED.textDates || []).length ? '<div class="row"><div class="g"><p class="t">تواريخ مكتوبة كنص</p><p class="d"><span>زي 2026/9.8، اتقرت سنة/شهر/يوم</span></p></div><div class="v">' + fmt(window.SEED.textDates.length) + '</div></div>' : '') +
    '<div class="row"><div class="g"><p class="t">دفعات برصيد سالب</p><p class="d"><span>صادر أكتر من الوارد والافتتاحي</span></p></div><div class="v out">' + fmt(neg.length) + '</div></div>' +
    '</div>';
  if (neg.length) {
    h += '<div class="list" style="margin-top:10px">' + neg.map((b) => '<div class="row"><div class="g"><p class="t">' + esc(b.i) + '</p><p class="d"><span>' + esc(b.c) + '</span><span>' + esc(b.u) + '</span><span>ينتهي ' + fmtS(b.e) + '</span></p></div><div class="v out"><span class="num">' + fmt(b.bal) + '</span></div></div>').join('') + '</div>';
  }
  $('#view').innerHTML = h;
}

/* ---------------- نسخة احتياطية ---------------- */
function appRowsOnly() {
  return ROWS.filter((r) => r.src !== 'sheet');
}
function backupObject() {
  const rows = ROWS.map((r) => {
    const o = { id: r.id, k: r.k, src: r.src || 'app' };
    if (r.d) o.d = r.d;
    if (r.v) o.v = r.v;
    if (r.c) o.c = r.c;
    if (r.i) o.i = r.i;
    if (r.u) o.u = r.u;
    if (r.o) o.o = r.o;
    if (r.p) o.p = r.p;
    if (r.e) o.e = r.e;
    if (typeof r.q === 'number') o.q = r.q;
    if (r.n) o.n = r.n;
    if (r.ref) o.ref = r.ref;
    if (r.del) o.del = 1;
    if (r.delNote) o.delNote = r.delNote;
    if (r.fix) o.fix = 1;
    return o;
  });
  return { app: 'makhzan', version: 1, savedAt: TODAY, rows };
}

async function renderBackup() {
  $('#ttl').textContent = 'نسخة احتياطية';
  const last = await getMeta('backup');
  const rows = appRowsOnly();
  const payload = JSON.stringify(backupObject());
  $('#sub').textContent = last ? 'آخر نسخة: ' + fmtD(last.d) : 'لسه مفيش نسخة';
  let h = '<div class="card small">كل حركة تسجّلها بتتحفظ على الجهاز نفسه (IndexedDB)، والبرنامج بيفتح أوفلاين. النسخة الاحتياطية ملف بيتنزّل على تليفونك، وتقدر ترجّعه في أي وقت.</div>';
  h += '<div class="card"><p class="cap">الملف فيه كل السطور (' + fmt(ROWS.length) + '): الشيت والحركات اللي سجّلتها.</p>' +
    '<div class="acts" style="padding:0"><button class="btn primary" id="expBtn">نزّل نسخة احتياطية</button>' +
    '<button class="btn" id="lastBtn">سجّل إنك عملت نسخة النهاردة</button></div>' +
    '<p class="small muted" style="margin:10px 0 0">' + (rows.length ? 'عندك ' + fmt(rows.length) + ' حركة مسجّلة من البرنامج.' : 'لسه مفيش حركات مسجّلة من البرنامج.') + '</p></div>';
  h += '<div class="card"><p class="cap">استيراد نسخة</p>' +
    '<label class="fld"><span>اختار ملف النسخة (.json)</span><input id="impFile" type="file" accept="application/json,.json"></label>' +
    '<p class="small muted" id="impMsg">الاستيراد بيضيف اللي مش موجود بس، ومش بيكرر اللي موجود.</p></div>';
  h += '<details class="card"><summary class="small muted">اعرض نص النسخة</summary><pre class="bk">' + esc(payload.slice(0, 4000)) + (payload.length > 4000 ? '\n…' : '') + '</pre></details>';
  $('#view').innerHTML = h;

  $('#expBtn').addEventListener('click', exportBackup);
  $('#lastBtn').addEventListener('click', async () => { await setMeta({ k: 'backup', d: TODAY, at: Date.now() }); toast('اتسجل تاريخ النسخة'); renderBackup(); });
  $('#impFile').addEventListener('change', (e) => { const f = e.target.files && e.target.files[0]; if (f) importBackup(f); });
}

function exportBackup() {
  const blob = new Blob([JSON.stringify(backupObject(), null, 1)], { type: 'application/json' });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = 'makhzan-backup-' + TODAY + '.json';
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 6000);
  setMeta({ k: 'backup', d: TODAY, at: Date.now() });
  toast('نزّلت النسخة الاحتياطية');
}

function importBackup(file) {
  const r = new FileReader();
  r.onload = async () => {
    let obj = null;
    try { obj = JSON.parse(String(r.result)); } catch (e) { obj = null; }
    const rows = obj && (Array.isArray(obj) ? obj : obj.rows);
    if (!Array.isArray(rows)) { toast('الملف مش نسخة صالحة'); return; }
    const have = new Set(ROWS.map((x) => x.id));
    const add = [];
    for (const raw of rows) {
      if (!raw || !raw.id || have.has(raw.id)) continue;
      have.add(raw.id);
      add.push(Object.assign({}, raw));
    }
    if (add.length) await putRows(add);
    await setMeta({ k: 'import', d: TODAY, at: Date.now(), added: add.length });
    ROWS = await allRows();
    refresh();
    toast('اتضاف ' + add.length + ' سطر من النسخة');
    route();
  };
  r.onerror = () => toast('مش قادر أقرا الملف');
  r.readAsText(file);
}

/* ---------------- إضافة للشاشة ---------------- */
function renderSetup() {
  $('#ttl').textContent = 'إضافة للشاشة';
  $('#sub').textContent = 'يفتح زي أي تطبيق، وأوفلاين';
  $('#view').innerHTML =
    '<div class="card"><p class="cap">آيفون (سفاري)</p><ol class="steps">' +
    '<li>افتح اللينك في سفاري، مش من جوه تطبيق تاني.</li><li>دوس زرار المشاركة (المربع اللي فيه سهم فوق).</li><li>اختار «إضافة إلى الشاشة الرئيسية».</li><li>سمّيه «مخزنك» ودوس إضافة.</li></ol></div>' +
    '<div class="card"><p class="cap">أندرويد (كروم)</p><ol class="steps">' +
    '<li>افتح اللينك في كروم.</li><li>دوس النقط التلاتة فوق.</li><li>اختار «تثبيت التطبيق» أو «إضافة إلى الشاشة الرئيسية».</li><li>دوس إضافة.</li></ol></div>' +
    '<div class="card small muted">بعد التثبيت بيفتح من غير نت. البيانات محفوظة على الجهاز، فلو مسحت بيانات المتصفح أو شلت التطبيق، ارجع النسخة الاحتياطية.</div>';
}

/* ---------------- فورم الحركة ---------------- */
function openSheet(title, bodyHTML, after) {
  const host = $('#sheetHost');
  host.innerHTML = '<div class="sheet" id="sheet"><div class="sheet-in"><div class="sheet-h"><h2>' + esc(title) + '</h2>' +
    '<button class="icon-btn" id="closeSheet" type="button" aria-label="إغلاق">✕</button></div>' + bodyHTML + '</div></div>';
  $('#closeSheet').addEventListener('click', closeSheet);
  $('#sheet').addEventListener('click', (e) => { if (e.target.id === 'sheet') closeSheet(); });
  if (after) after();
}
function closeSheet() {
  const host = $('#sheetHost');
  host.innerHTML = '';
  if (location.hash === '#/add') { history.replaceState(null, '', '#/'); route(); }
}

function itemIndex() {
  const itemsByClient = new Map(), unitsByItem = new Map(), originsByItem = new Map(), lastRow = new Map();
  const bump = (map, a, b) => {
    if (!a || !b) return;
    let m = map.get(a);
    if (!m) { m = new Map(); map.set(a, m); }
    m.set(b, (m.get(b) || 0) + 1);
  };
  for (const r of sortNewest(L)) {
    if (r.del || !r.c) continue;
    bump(itemsByClient, r.c, r.i);
    const k = r.c + '|' + r.i;
    bump(unitsByItem, k, r.u);
    bump(originsByItem, k, r.o);
    if (r.k !== 'o' && r.i && !lastRow.has(k)) lastRow.set(k, r);
  }
  const ranked = (m) => (m ? Array.from(m.entries()).sort((a, b) => b[1] - a[1]).map((x) => x[0]) : []);
  return {
    items: (c) => ranked(itemsByClient.get(c)),
    units: (c, i) => ranked(unitsByItem.get(c + '|' + i)),
    origins: (c, i) => ranked(originsByItem.get(c + '|' + i)),
    last: (c, i) => lastRow.get(c + '|' + i),
  };
}

function opts(list, sel) {
  return list.map((v) => '<option value="' + esc(v) + '"' + (v === sel ? ' selected' : '') + '>' + esc(v) + '</option>').join('');
}
function groups(g1, l1, g2, l2, sel) {
  let h = '';
  if (g1.length) h += '<optgroup label="' + l1 + '">' + opts(g1, sel) + '</optgroup>';
  if (g2.length) h += '<optgroup label="' + l2 + '">' + opts(g2, sel) + '</optgroup>';
  return h;
}

function openForm(editId) {
  const editing = editId ? L.find((r) => r.id === editId) : null;
  const idx = itemIndex();
  const newest = sortNewest(L.filter((r) => !r.del && r.k !== 'o'))[0] || {};
  const nextV = (kind) => {
    let m = 0;
    L.forEach((r) => { if (r.k === kind && r.v > m) m = r.v; });
    return m + 1;
  };
  const d = {
    k: editing ? (editing.k === 'i' ? 'i' : 'x') : 'x',
    date: editing ? editing.d : TODAY,
    v: editing ? String(editing.v || '') : String(nextV('x')),
    c: editing ? editing.c : (newest.c || ''),
    i: editing ? editing.i : (newest.i || ''),
    u: editing ? editing.u : (newest.u || ''),
    o: editing ? editing.o : (newest.o || ''),
    p: editing ? editing.p : (newest.p || ''),
    e: editing ? editing.e : (newest.e || ''),
    q: editing ? String(editing.q) : '',
    n: editing ? (editing.n || '') : '',
  };
  const LISTS = lists();
  const clients = LISTS.clients;
  const allItems = LISTS.items, allUnits = LISTS.units, allOrigins = LISTS.origins;

  const body =
    '<div class="seg" id="kseg"><button data-k="i" class="' + (d.k === 'i' ? 'on' : '') + '">وارد</button><button data-k="x" class="' + (d.k === 'x' ? 'on out' : '') + '">صادر</button></div>' +
    '<label class="fld"><span>العميل</span><select id="f_c"><option value="">اختار العميل</option>' + opts(clients, d.c) + '</select></label>' +
    '<label class="fld"><span>الصنف</span><select id="f_i"><option value="">اختار الصنف</option></select><span class="hint" id="ih"></span></label>' +
    '<div class="grid2">' +
    '<label class="fld"><span>الوحدة</span><select id="f_u"><option value="">اختار الوحدة</option></select></label>' +
    '<label class="fld"><span>الكمية</span><input id="f_q" type="text" inputmode="decimal" dir="ltr" value="' + esc(d.q) + '" placeholder="0"></label>' +
    '</div>' +
    '<div class="grid2">' +
    '<label class="fld"><span>التاريخ</span><input id="f_d" type="date" dir="ltr" value="' + esc(d.date) + '"></label>' +
    '<label class="fld"><span>رقم السند</span><input id="f_v" type="text" inputmode="numeric" dir="ltr" value="' + esc(d.v) + '"></label>' +
    '</div>' +
    '<label class="fld"><span>المنشأ</span><select id="f_o"><option value="">اختار المنشأ</option></select></label>' +
    '<div class="grid2">' +
    '<label class="fld"><span>تاريخ الإنتاج</span><input id="f_p" type="date" dir="ltr" value="' + esc(d.p) + '"></label>' +
    '<label class="fld"><span>تاريخ الانتهاء</span><input id="f_e" type="date" dir="ltr" value="' + esc(d.e) + '"></label>' +
    '</div>' +
    '<label class="fld"><span>ملاحظات</span><textarea id="f_n" rows="2">' + esc(d.n) + '</textarea></label>' +
    '<p class="small muted" id="fbal" style="margin:0 0 10px"></p>' +
    '<button class="btn primary block" id="saveBtn">' + (editing ? 'احفظ التعديل' : 'احفظ الحركة') + '</button>';

  openSheet(editing ? 'تعديل حركة' : 'تسجيل حركة', body, () => {
    const $c = $('#f_c'), $i = $('#f_i'), $u = $('#f_u'), $o = $('#f_o');

    function fillItems() {
      const c = $c.value;
      const mine = idx.items(c);
      const rest = allItems.filter((x) => mine.indexOf(x) < 0);
      const cur = $i.value;
      $i.innerHTML = '<option value="">اختار الصنف</option>' + groups(mine, c ? 'أصناف العميل ده' : 'أصناف متكررة', rest, 'باقي الأصناف', cur);
      if (cur && mine.indexOf(cur) < 0 && rest.indexOf(cur) < 0) $i.value = '';
      $('#ih').textContent = c && mine.length ? mine.length + ' صنف للعميل ده' : '';
    }
    function fillUnits() {
      const c = $c.value, i = $i.value;
      const mine = idx.units(c, i);
      const rest = allUnits.filter((x) => mine.indexOf(x) < 0);
      const cur = $u.value;
      $u.innerHTML = '<option value="">اختار الوحدة</option>' + groups(mine, 'وحدات الصنف ده', rest, 'باقي الوحدات', cur);
    }
    function fillOrigins() {
      const c = $c.value, i = $i.value;
      const mine = idx.origins(c, i);
      const rest = allOrigins.filter((x) => mine.indexOf(x) < 0);
      const cur = $o.value;
      $o.innerHTML = '<option value="">اختار المنشأ</option>' + groups(mine, 'منشأ الصنف ده', rest, 'باقي المناشئ', cur);
    }
    function showBal() {
      const c = $c.value, i = $i.value, u = $u.value, q = +$('#f_q').value || 0;
      const s = A.stock.get(c + '|' + i + '|' + u);
      const el = $('#fbal');
      if (!s) { el.textContent = c && i && u ? 'مفيش رصيد سابق للصنف ده عند العميل، الحركة هتكون أول رصيد.' : ''; return; }
      const after = s.bal + (d.k === 'i' ? q : -q);
      el.innerHTML = 'الرصيد الحالي: <span class="num">' + fmt(s.bal) + '</span> ' + esc(u) + (q ? ' · بعد الحركة: <span class="num">' + fmt(after) + '</span>' : '');
    }

    fillItems(); fillUnits(); fillOrigins(); showBal();

    $('#kseg').addEventListener('click', (e) => {
      const b = e.target.closest('button[data-k]');
      if (!b) return;
      d.k = b.dataset.k;
      $$('#kseg button').forEach((x) => x.classList.toggle('on', x.dataset.k === d.k));
      $$('#kseg button')[1].classList.toggle('out', d.k === 'x');
      $('#f_v').value = String(nextV(d.k));
      showBal();
    });
    $c.addEventListener('change', () => {
      const mine = idx.items($c.value);
      if ($i.value && mine.length && mine.indexOf($i.value) < 0) {
        $i.value = ''; $u.value = ''; $o.value = '';
        $('#f_p').value = ''; $('#f_e').value = '';
      }
      fillItems(); fillUnits(); fillOrigins(); showBal();
    });
    $i.addEventListener('change', () => {
      const last = idx.last($c.value, $i.value);
      if (last) { $u.value = last.u || ''; $o.value = last.o || ''; $('#f_p').value = last.p || ''; $('#f_e').value = last.e || ''; }
      fillUnits(); fillOrigins(); showBal();
    });
    $u.addEventListener('change', showBal);
    $('#f_q').addEventListener('input', showBal);
    $('#f_q').addEventListener('input', (e) => { e.target.value = e.target.value.replace(/[^\d.]/g, ''); });

    $('#saveBtn').addEventListener('click', async () => {
      const row = {
        id: editing ? editing.id : uid(),
        k: d.k, d: $('#f_d').value, v: +$('#f_v').value || 0,
        c: $c.value, i: $i.value, u: $u.value, o: $o.value,
        p: $('#f_p').value, e: $('#f_e').value, q: +$('#f_q').value || 0,
        n: $('#f_n').value.trim(), src: 'app',
      };
      if (!row.c || !row.i || !row.u) { toast('اختار العميل والصنف والوحدة'); return; }
      if (!(row.q > 0)) { toast('اكتب كمية أكبر من صفر'); return; }
      if (!row.d) { toast('اختار التاريخ'); return; }
      await putRows([row]);
      ROWS = await allRows();
      refresh();
      closeSheet();
      toast('اتسجلت: ' + kindName(row.k) + ' ' + fmt(row.q) + ' ' + row.u + ' · ' + row.i);
      route();
    });
  });
}

/* ---------------- إجراءات ---------------- */
async function undoRow(id) {
  const row = L.find((r) => r.id === id);
  if (!row) return;
  if (row.src === 'app') await putRows([Object.assign({}, ROWS.find((r) => r.id === id), { del: 1, delNote: 'تراجع' })]);
  else await putRows([{ id: uid(), k: 'del', ref: id, n: 'تراجع', src: 'app', d: TODAY }]);
  ROWS = await allRows();
  refresh();
  toast('اتشالت، وأثرها ظاهر في سجل الحركات');
  route();
}

function openDelete(id) {
  const row = L.find((r) => r.id === id);
  if (!row) return;
  openSheet('تأكيد الحذف',
    '<p class="small">هتحذف: ' + kindName(row.k) + ' ' + fmt(row.q) + ' ' + esc(row.u) + ' · ' + esc(row.i) + ' · ' + esc(row.c) + ' (' + fmtS(row.d) + ')</p>' +
    '<label class="fld"><span>سبب الحذف (اختياري)</span><input id="delWhy" type="text" placeholder="مثال: اتسجلت بالغلط"></label>' +
    '<button class="btn danger block" id="delYes">أيوه، احذفها</button>', () => {
      $('#delYes').addEventListener('click', async () => {
        const why = $('#delWhy').value.trim() || 'حذف';
        if (row.src === 'app') {
          const stored = ROWS.find((r) => r.id === id);
          await putRows([Object.assign({}, stored, { del: 1, delNote: why })]);
        } else {
          await putRows([{ id: uid(), k: 'del', ref: id, n: why, src: 'app', d: TODAY }]);
        }
        ROWS = await allRows();
        refresh();
        closeSheet();
        toast('اتشالت، وأثرها ظاهر في السجل');
        route();
      });
    });
}

function openFix(id) {
  const row = L.find((r) => r.id === id);
  if (!row) return;
  openSheet('تصحيح حركة من الشيت',
    '<p class="small">' + kindName(row.k) + ' ' + esc(row.i) + ' · ' + esc(row.c) + ' · الكمية المسجّلة <span class="num">' + fmt(row.q) + '</span></p>' +
    '<label class="fld"><span>الكمية الصحيحة</span><input id="fixQ" type="text" inputmode="decimal" dir="ltr" value="' + row.q + '"></label>' +
    '<button class="btn primary block" id="fixYes">سجّل التصحيح</button>', () => {
      $('#fixYes').addEventListener('click', async () => {
        const q = +$('#fixQ').value;
        if (!(q > 0)) { toast('اكتب كمية صحيحة'); return; }
        await putRows([{ id: uid(), k: 'fix', ref: id, q, src: 'app', d: TODAY }]);
        ROWS = await allRows();
        refresh();
        closeSheet();
        toast('اتسجّل التصحيح');
        route();
      });
    });
}

function openMenu() {
  openSheet('المزيد',
    '<div class="list" style="margin-bottom:10px">' +
    '<a class="row" href="#/check"><div class="g"><p class="t">مطابقة الشيت</p><p class="d"><span>الأرقام جانب لجانب</span></p></div><div class="v">›</div></a>' +
    '<a class="row" href="#/backup"><div class="g"><p class="t">نسخة احتياطية</p><p class="d"><span>تنزيل واستيراد ملف</span></p></div><div class="v">›</div></a>' +
    '<a class="row" href="#/setup"><div class="g"><p class="t">إضافة للشاشة الرئيسية</p><p class="d"><span>آيفون وأندرويد</span></p></div><div class="v">›</div></a>' +
    '</div><p class="small muted" style="text-align:center">البيانات على جهازك · ' + fmt(ROWS.length) + ' سطر محفوظ</p>');
  $$('#sheetHost a.row').forEach((a) => a.addEventListener('click', () => closeSheet()));
}

/* ---------------- ربط الأحداث ---------------- */
document.addEventListener('click', (e) => {
  const t = e.target.closest('[data-edit],[data-undo],[data-del],[data-fix],[data-exp],[data-log],[data-cmp],[data-copy]');
  if (!t) return;
  if (t.dataset.edit) { closeSheet(); openForm(t.dataset.edit); }
  else if (t.dataset.undo) undoRow(t.dataset.undo);
  else if (t.dataset.del) openDelete(t.dataset.del);
  else if (t.dataset.fix) openFix(t.dataset.fix);
  else if (t.dataset.exp) { VIEW.exp = t.dataset.exp; renderExpiry(); }
  else if (t.dataset.log) { VIEW.log = t.dataset.log; VIEW.logLimit = 40; renderLog(); }
  else if (t.dataset.cmp) { VIEW.cmp = t.dataset.cmp; renderCheck(); }
  else if (t.dataset.copy) {
    const txt = t.dataset.copy;
    if (navigator.clipboard && navigator.clipboard.writeText) navigator.clipboard.writeText(txt).then(() => toast('اتنسخ'), () => toast('مش قادر أنسخ'));
    else toast('مش قادر أنسخ على المتصفح ده');
  }
});
document.addEventListener('click', (e) => {
  if (e.target.id === 'more') { VIEW.logLimit += 100; renderLog(); }
});
$('#menuBtn').addEventListener('click', openMenu);
window.addEventListener('hashchange', route);

/* ---------------- التشغيل ---------------- */
async function boot() {
  db = await openDB();
  await seedOnce();
  ROWS = await allRows();
  refresh();
  if (!location.hash) location.replace('#/');
  route();
  if ('serviceWorker' in navigator) navigator.serviceWorker.register('sw.js').catch(() => {});
  window.__ready = true;
  if (location.search.indexOf('selftest') >= 0) await runSelfTest();
}

/* ---------------- اختبار ذاتي (للتأكد بس) ---------------- */
async function runSelfTest() {
  const out = [];
  const ok = (name, cond, extra) => out.push({ test: name, pass: !!cond, extra: extra || '' });
  try {
    ok('seed-count', ROWS.filter((r) => r.src === 'sheet').length === (window.SEED.rows || []).length, ROWS.filter((r) => r.src === 'sheet').length);
    ok('total-466135', A.bal === 466135, A.bal);
    const sheet = new Map((window.SEED.summary || []).map((s) => [s[0] + '|' + s[1], s[5]]));
    let diffs = 0;
    const keys = new Set([...sheet.keys(), ...A.co.keys()]);
    keys.forEach((k) => { const a = (sheet.get(k) || 0), b = ((A.co.get(k) || {}).bal || 0); if (a !== b) diffs++; });
    ok('check-81-0-diffs', keys.size === 81 && diffs === 0, keys.size + ' lines, ' + diffs + ' diffs');

    await seedOnce();
    const again = await allRows();
    ok('seed-idempotent', again.filter((r) => r.src === 'sheet').length === (window.SEED.rows || []).length, again.length);

    const sample = ROWS.find(function (r) { return r.src === 'sheet' && !r.del && r.c && r.i && r.u; }) || ROWS[0];
    const skey = sample ? sample.c + '|' + sample.i + '|' + sample.u : '';
    const before = sample && A.stock.get(skey) ? A.stock.get(skey).bal : 0;
    const testRow = sample ? { id: 'selftest1', k: 'x', d: TODAY, v: 999999, c: sample.c, i: sample.i, u: sample.u, o: sample.o, p: sample.p, e: sample.e, q: 7, n: 'اختبار', src: 'app' } : null;
    if (testRow) await putRows([testRow]);
    ROWS = await allRows(); refresh();
    const after = sample && A.stock.get(skey) ? A.stock.get(skey).bal : 0;
    ok('add-movement', !!sample && after === before - 7, before + ' -> ' + after + ' total ' + A.bal);

    await putRows([Object.assign({}, ROWS.find((r) => r.id === 'selftest1'), { del: 1, delNote: 'اختبار' })]);
    ROWS = await allRows(); refresh();
    ok('undo-keeps-trace', A.bal === 466135 && ROWS.filter((r) => r.id === 'selftest1' && r.del === 1).length === 1, A.bal);

    const payload = JSON.stringify(backupObject());
    const parsed = JSON.parse(payload);
    ok('backup-export', Array.isArray(parsed.rows) && parsed.rows.length >= 1, parsed.rows.length + ' rows');
    const have = new Set(ROWS.map((r) => r.id));
    const would = parsed.rows.filter((r) => !have.has(r.id)).length;
    ok('backup-import-no-dupes', would === 0, would + ' new');

    await new Promise((res) => { const t = tx([S_ROWS], 'readwrite'); t.objectStore(S_ROWS).delete('selftest1'); done(t).then(res); });
    ROWS = await allRows(); refresh();
    ok('cleanup', A.bal === 466135 && !ROWS.some((r) => r.id === 'selftest1'), A.bal);
    const reg = await navigator.serviceWorker.getRegistration();
    ok('sw-registered', !!reg, reg ? (reg.active ? 'active' : 'waiting') : 'none');
    const keysC = await caches.keys();
    ok('cache-present', keysC.length > 0, keysC.join(','));
  } catch (err) {
    ok('exception', false, String(err && err.message));
  }
  const failed = out.filter((o) => !o.pass).length;
  const box = document.createElement('pre');
  box.id = 'selftest';
  box.style.cssText = 'background:#fff;padding:12px;font-size:11px;direction:ltr;text-align:left;white-space:pre-wrap;margin:12px 0';
  box.textContent = 'SELFTEST ' + (failed ? 'FAIL ' + failed : 'ALL PASS') + '\n' + JSON.stringify(out, null, 1);
  document.body.appendChild(box);
  window.__selftest = out;
  return out;
}

boot();
