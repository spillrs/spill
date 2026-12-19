'use strict';
const $ = s => document.querySelector(s);
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const icon = name => `<svg aria-hidden="true"><use href="#${name}"/></svg>`;
const booleanValue = (value, yes = 'Yes', no = 'No') => `<span class="boolean-value ${value ? 'yes' : 'no'}">${icon(value ? 'check' : 'close')}${esc(value ? yes : no)}</span>`;
const trimNumber = (n, decimals = 4) => Number.isFinite(n) ? String(Number(n.toFixed(decimals))) : '0';
async function copyText(text) {
  if (navigator.clipboard && navigator.clipboard.writeText) {
    try {
      await navigator.clipboard.writeText(text);
      return;
    } catch {}
  }
  const active = document.activeElement;
  const host = active?.closest('dialog') || document.body;
  const area = document.createElement('textarea');
  area.value = text;
  area.setAttribute('readonly', '');
  area.style.cssText = 'position:fixed;top:0;left:-9999px;opacity:0';
  host.appendChild(area);
  area.focus({preventScroll: true});
  area.select();
  let ok = false;
  try { ok = document.execCommand('copy'); } finally {
    area.remove();
    if (active && typeof active.focus === 'function') active.focus({preventScroll: true});
  }
  if (!ok) throw new Error('copy failed');
}
function hasSelectionInside(element) {
  const sel = window.getSelection();
  if (!sel || sel.isCollapsed || !sel.toString()) return false;
  return (sel.anchorNode && element.contains(sel.anchorNode)) || (sel.focusNode && element.contains(sel.focusNode));
}
// Refresh dynamic panes without dropping scroll offsets, text selection, or keyboard focus.
function replaceContent(element, html) {
  if (element.spillHTML === html || hasSelectionInside(element)) return;
  const active = document.activeElement;
  const key = element.contains(active) ? active.dataset.focusKey : null;
  const previous = key ? [...element.querySelectorAll('[data-focus-key]')].indexOf(active) : -1;
  const top = element.scrollTop, left = element.scrollLeft;
  const innerScrolls = [...element.querySelectorAll('.telemetry-scroll')].map(el => [el.scrollTop, el.scrollLeft]);
  element.innerHTML = html;
  element.spillHTML = html;
  [...element.querySelectorAll('.telemetry-scroll')].forEach((el, i) => {
    if (innerScrolls[i]) { el.scrollTop = innerScrolls[i][0]; el.scrollLeft = innerScrolls[i][1]; }
  });
  if (key) {
    const targets = [...element.querySelectorAll('[data-focus-key]')].filter(el => !el.disabled);
    const target = targets.find(el => el.dataset.focusKey === key) || targets[Math.min(previous, targets.length-1)];
    (target || $('#search')).focus({preventScroll:true});
  }
  element.scrollTop = top; element.scrollLeft = left;
}
const bytes = n => {
  if (n == null) return '—';
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
  let i = 0;
  while (n >= 1024 && i < units.length - 1) { n /= 1024; i++; }
  return `${n.toFixed(i ? 1 : 0)} ${units[i]}`;
};
const rate = n => n > 0 ? `${bytes(n)}/s` : '—';
const progress = t => t.metadata_pending ? null : t.completed ? 100 : Math.min(99.9, 100 * t.wanted_verified_bytes / (t.wanted_bytes || 1));
const filters = [
  ['all','grid','All torrents'],
  ['downloading','down','Downloading'],
  ['checking','refresh','Checking'],
  ['seeding','up','Seeding'],
  ['paused','pause','Paused'],
  ['queued','clock','Queued'],
  ['error','alert','Needs attention'],
];
const nameCollator = new Intl.Collator(undefined, {numeric: true, sensitivity: 'base'});
let torrents = [], torrentsById = new Map(), selected = new Set(), lastClickedId = null, focused = null;
let focusedDetail = null, detailRequest = 0;
const rowCache = new Map();
let searchTimer = null;
let filter = filters.some(f => f[0] === localStorage.getItem('spill-filter')) ? localStorage.getItem('spill-filter') : 'all';
let query = '';
let sortKey = localStorage.getItem('spill-sort') || 'name';
let direction = Number(localStorage.getItem('spill-dir')) === -1 ? -1 : 1;
let tab = 'overview';
let detailHeight = Math.max(60, Number(localStorage.getItem('spill-detail-height')) || 245);
let initialized = false, online = false, restarted = false, busy = false, refreshPromise, pollTimer, health = null, lastUpdated = null;
let fileCache = null, fileError = '', fileLoading = null, fileRequest = 0, fileOffset = 0, fileUpdated = 0, fileFilter = '';
let pendingPriorities = new Map();
function resetFiles() {
  fileCache = null; fileError = ''; fileLoading = null;
  fileOffset = 0; fileUpdated = 0; fileFilter = ''; fileRequest++;
  pendingPriorities.clear();
}
function resetDetail() {
  focusedDetail = null;
  detailRequest++;
}
const matches = (t, key) => {
  if (key === 'all') return true;
  if (key === 'downloading') return ['starting', 'metadata', 'downloading'].includes(t.state);
  if (key === 'checking') return ['checking', 'recovering'].includes(t.state);
  if (key === 'error') return !!(t.last_error || t.tracker_error || t.transfer?.metadata_error || t.state === 'retrying');
  return t.state === key;
};
const matchesQuery = (t, q) => {
  if (!q) return true;
  return t.nameLower.includes(q) || t.idLower.includes(q) ||
    (t.v1Lower && t.v1Lower.includes(q)) || (t.v2Lower && t.v2Lower.includes(q)) ||
    (t.dirLower && t.dirLower.includes(q));
};
const visible = () => {
  const q = query.toLowerCase();
  return torrents.filter(t => matches(t, filter) && matchesQuery(t, q)).sort((a,b) => {
    if (sortKey === 'eta') {
      if (a.etaSeconds === b.etaSeconds) return 0;
      if (a.etaSeconds === Infinity) return 1;
      if (b.etaSeconds === Infinity) return -1;
      return (a.etaSeconds - b.etaSeconds) * direction;
    }
    const x = sortKey === 'size' ? a.total_bytes : sortKey === 'progress' ? progress(a) : a[sortKey];
    const y = sortKey === 'size' ? b.total_bytes : sortKey === 'progress' ? progress(b) : b[sortKey];
    return (typeof x === 'string' ? nameCollator.compare(x, y) : (x ?? -1) - (y ?? -1)) * direction;
  });
};
function pruneSelection() {
  const shown = new Set(visible().map(t => t.id));
  selected = new Set([...selected].filter(id => shown.has(id)));
}
function updateTheme() {
  $('#theme-button').setAttribute('aria-pressed',String(document.documentElement.dataset.theme === 'dark'));
  $('meta[name="theme-color"]').content = getComputedStyle(document.documentElement).getPropertyValue('--paper').trim();
}
$('#theme-button').onclick = () => {
  const theme = document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark';
  document.documentElement.dataset.theme = theme;
  localStorage.setItem('spill-theme',theme);
  updateTheme();
};
updateTheme();
let toastTimer;
function notify(message) {
  $('#toast').textContent = message; $('#toast').hidden = false;
  clearTimeout(toastTimer); toastTimer = setTimeout(() => $('#toast').hidden = true, 6000);
}
function showDialogError(selector, message) {
  const el = $(selector);
  if (!el) { notify(message); return; }
  el.textContent = message;
  el.hidden = !message;
}
function connection(ok, message, authFailed = false) {
  online = ok;
  restarted = authFailed;
  $('#overview-bar').classList.toggle('stale', initialized && !ok);
  $('#daemon-button').dataset.connection = ok ? 'connected' : 'disconnected';
  $('#daemon-button').setAttribute('aria-label',`Daemon status: ${ok ? 'connected' : 'disconnected'}`);
  $('#daemon-button').title = ok ? 'Connected · View daemon status' : 'Disconnected · View last daemon status';
  const status = $('#connection-status');
  if (ok) {
    status.textContent = '';
  } else if (authFailed) {
    status.innerHTML = `Daemon restarted <button type="button" class="secondary" id="reload-page">Reload</button>`;
    $('#reload-page').onclick = () => window.location.reload();
  } else {
    status.textContent = `Disconnected · ${message}`;
  }
}
async function request(path, body, binary = false) {
  const response = await fetch(path, {
    method: 'POST',
    headers: {'X-Spill-Token': token, 'Content-Type': binary ? 'application/x-bittorrent' : 'application/json'},
    body: binary ? body : JSON.stringify(body),
    signal: AbortSignal.timeout(35000)
  });
  const value = await response.json().catch(() => ({}));
  if (response.status === 401) {
    const err = new Error('Daemon restarted; reload this page.');
    err.auth = true;
    throw err;
  }
  if (!response.ok || value.code !== 0) {
    throw new Error(value.error || `HTTP ${response.status}`);
  }
  return value.data;
}
const api = (op, fields = {}) => request('/api', {op, ...fields});
function transferRow(row) {
  const down = row.transfer?.download_bytes_per_second || 0;
  const remaining = Math.max(0, (row.wanted_bytes || 0) - (row.wanted_verified_bytes || 0));
  const etaSeconds = remaining && down > 0 ? remaining / down : Infinity;
  const name = row.name || row.id;
  const basis = row.data_bytes || row.total_bytes || 0;
  const ratio = basis ? (row.uploaded_bytes || 0) / basis : 0;
  return {...row, name, metadata_pending:row.total_bytes === null,
    nameLower:name.toLowerCase(), idLower:row.id.toLowerCase(),
    v1Lower:row.v1 ? row.v1.toLowerCase() : '', v2Lower:row.v2 ? row.v2.toLowerCase() : '',
    dirLower:row.output_dir ? row.output_dir.toLowerCase() : '',
    ratio, down, up:row.transfer?.upload_bytes_per_second || 0, peers:row.transfer?.active_peers || 0,
    etaSeconds, eta:Number.isFinite(etaSeconds) ? duration(1000 * etaSeconds) : '—'};
}
async function refreshDetail() {
  const id = focused;
  if (!id || !online) return;
  const req = ++detailRequest;
  try {
    const value = await api('get', {id});
    if (focused === id && req === detailRequest) {
      focusedDetail = transferRow(value);
      renderDetail();
    }
  } catch (error) {
    if (error.auth) connection(false, error.message, true);
  }
}
function refresh() {
  if (refreshPromise) return refreshPromise;
  refreshPromise = (async () => {
    try {
      const detailId = focused;
      const detailReq = detailId ? ++detailRequest : 0;
      const [value, detail] = await Promise.all([
        api('status', {summary: true}),
        detailId ? api('get', {id: detailId}).catch(e => { if (e.auth) throw e; return null; }) : Promise.resolve(null),
      ]);
      initialized = true;
      health = value.health;
      lastUpdated = new Date();
      $('#daemon-version').textContent = `spill v${health.version}`;
      torrents = value.torrents.map(transferRow);
      torrentsById = new Map(torrents.map(t => [t.id, t]));
      selected = new Set([...selected].filter(id => torrentsById.has(id)));
      if (!torrentsById.has(focused)) { focused = null; resetFiles(); resetDetail(); }
      else if (detail && focused === detailId && detailReq === detailRequest) {
        focusedDetail = transferRow(detail);
      }
      connection(true);
    } catch (error) {
      initialized = true;
      if (error.auth) {
        connection(false, error.message, true);
        if (!$('dialog[open]')) { window.location.reload(); return; }
      } else {
        connection(false, error.message, false);
      }
    }
    finally { render(); }
  })().finally(() => refreshPromise = null);
  return refreshPromise;
}
async function poll() {
  clearTimeout(pollTimer);
  if (restarted) return;
  if (!busy && !document.hidden) { await refresh(); await refreshFiles(); }
  if (!restarted) pollTimer = setTimeout(poll, 1000);
}
document.addEventListener('visibilitychange', () => {
  if (!document.hidden && !restarted) void poll();
});
async function refreshFiles(force = false) {
  if (!focused || !online || tab !== 'files') return;
  const id = focused;
  if (fileLoading === id || (!force && fileCache && fileCache.id === id && Date.now()-fileUpdated < 15000)) return;
  const req = ++fileRequest;
  fileLoading = id;
  try {
    const value = await api('files', {id});
    if (focused === id && req === fileRequest) {
      fileCache = {id, destination: value.destination, files: value.files};
      fileError = ''; fileUpdated = Date.now();
      if (fileOffset >= value.files.length) fileOffset = 0;
    }
  } catch (error) {
    if (focused === id && req === fileRequest) {
      fileError = error.message; fileUpdated = Date.now();
    }
  } finally {
    if (req === fileRequest) { fileLoading = null; renderDetail(); }
  }
}
function currentFilePage() {
  if (!fileCache || fileCache.id !== focused) return null;
  const needle = fileFilter.trim().toLowerCase();
  const list = needle
    ? fileCache.files.filter(f => (f.final_path ?? f.path).toLowerCase().includes(needle))
    : fileCache.files;
  if (fileOffset >= list.length) fileOffset = 0;
  const end = Math.min(fileOffset + 100, list.length);
  return {
    id: fileCache.id, offset: fileOffset,
    destination: fileCache.destination,
    files: list.slice(fileOffset, end),
    total_files: list.length,
    next_offset: end < list.length ? end : null
  };
}
function policy(t) {
  return [['trackers','TRK'],['dht','DHT'],['pex','PEX'],['web_seeds','WEB']].map(([key,label]) => `<span class="source-bit ${t.settings[key] ? '' : 'off'}">${label}</span>`).join('');
}
function torrentName(id) {
  return torrentsById.get(id)?.name || id.slice(0, 12);
}
function patchTorrentRows(tbody, rows) {
  if (hasSelectionInside(tbody)) return;
  const keep = new Set();
  for (const t of rows) keep.add(t.id);
  for (const [id, entry] of rowCache) {
    if (!keep.has(id)) {
      entry.tr.remove();
      rowCache.delete(id);
    }
  }
  let cursor = tbody.firstElementChild;
  for (const t of rows) {
    const p = progress(t);
    const tip = [t.last_error, t.transfer?.metadata_error && 'Metadata warning: '+t.transfer.metadata_error, t.tracker_error && 'Tracker warning: '+t.tracker_error, t.tracker_message].filter(Boolean).join('\n');
    const warn = (t.tracker_error || t.transfer?.metadata_error) && !t.last_error;
    const isSelected = selected.has(t.id);
    const cls = (isSelected ? 'selected ' : '') + t.state;
    const aria = `${t.name}, ${t.state}`;
    const cells = `<td><input type="checkbox" data-check data-focus-key="select-${esc(t.id)}" aria-label="Select ${esc(t.name)}" ${isSelected ? 'checked' : ''}></td>
      <td><div class="name-text"><strong title="${esc(t.name)}">${esc(t.name)}</strong>${t.remote ? '<span class="storage-badge" title="Remote S3 storage">S3</span>' : ''}</div></td>
      <td class="mono">${t.metadata_pending ? '—' : bytes(t.total_bytes)}</td>
      <td><div class="progress-wrap"><div class="progress-meta"><span>${p == null ? '—' : p.toFixed(1)+'%'}</span></div><div class="progress-track"><i style="width:${p || 0}%"></i></div></div></td>
      <td class="status-cell" title="${esc(tip)}"><span class="status ${t.last_error ? 'has-error' : esc(t.state)}">${t.last_error ? icon('alert')+'Error' : esc(t.state)}</span>${warn ? ` <span class="tracker-warning" role="img" aria-label="Warning">${icon('alert')}</span>` : ''}</td>
      <td class="mono total" title="${esc(t.downloaded_bytes)} bytes, lifetime">${bytes(t.downloaded_bytes)}</td><td class="mono total" title="${esc(t.uploaded_bytes)} bytes, lifetime">${bytes(t.uploaded_bytes)}</td>
      <td class="mono">${t.metadata_pending ? '—' : t.ratio.toFixed(2)}</td>
      <td class="mono speed-down">${rate(t.down)}</td><td class="mono speed-up">${rate(t.up)}</td><td class="mono">${t.peers}</td><td class="mono">${esc(t.eta)}</td>
      <td class="col-discovery"><span class="discovery-bits" title="Allowed by policy; not activity telemetry">${policy(t)}</span></td>`;
    let entry = rowCache.get(t.id);
    if (!entry) {
      const tr = document.createElement('tr');
      tr.dataset.id = t.id;
      tr.dataset.focusKey = `row-${t.id}`;
      tr.tabIndex = 0;
      tr.className = cls;
      tr.setAttribute('aria-label', aria);
      tr.innerHTML = cells;
      entry = {tr, cells, cls, aria};
      rowCache.set(t.id, entry);
    } else {
      if (entry.cls !== cls) { entry.tr.className = cls; entry.cls = cls; }
      if (entry.aria !== aria) { entry.tr.setAttribute('aria-label', aria); entry.aria = aria; }
      if (entry.cells !== cells) {
        const active = document.activeElement;
        const focusKey = entry.tr.contains(active) ? active.dataset.focusKey : null;
        entry.tr.innerHTML = cells;
        entry.cells = cells;
        if (focusKey && focusKey !== entry.tr.dataset.focusKey) {
          entry.tr.querySelector(`[data-focus-key="${CSS.escape(focusKey)}"]`)?.focus({preventScroll:true});
        }
      }
    }
    if (entry.tr === cursor) {
      cursor = cursor.nextElementSibling;
    } else {
      tbody.insertBefore(entry.tr, cursor);
    }
  }
}
function render() {
  const counts = {all: torrents.length, downloading: 0, checking: 0, seeding: 0, paused: 0, queued: 0, error: 0};
  let totalDown = 0, totalUp = 0, totalPeers = 0, allSelectedRemote = selected.size > 0;
  for (const t of torrents) {
    totalDown += t.down; totalUp += t.up; totalPeers += t.peers;
    if (t.state === 'starting' || t.state === 'metadata' || t.state === 'downloading') counts.downloading++;
    else if (t.state === 'checking' || t.state === 'recovering') counts.checking++;
    else if (t.state === 'seeding') counts.seeding++;
    else if (t.state === 'paused') counts.paused++;
    else if (t.state === 'queued') counts.queued++;
    if (t.last_error || t.tracker_error || t.transfer?.metadata_error || t.state === 'retrying') counts.error++;
    if (allSelectedRemote && selected.has(t.id) && !t.remote) allSelectedRemote = false;
  }
  replaceContent($('#navigation'), filters.map(([key,ic,label]) => {
    const count = counts[key];
    return `<button data-filter="${key}" data-focus-key="filter-${key}" aria-label="${label} (${count})" title="${label} (${count})" class="${key === filter ? 'active' : ''}" ${key === filter ? 'aria-current="page"' : ''}>${icon(ic)}<span class="label">${label}</span><span class="count">${count}</span></button>`;
  }).join(''));
  const rows = visible();
  $('#list-title').textContent = `${filters.find(f => f[0] === filter)[2]} · ${rows.length}`;
  patchTorrentRows($('#torrents'), rows);
  const empty = $('#empty');
  empty.hidden = rows.length > 0;
  if (!initialized) {
    empty.textContent = 'Loading torrents…';
  } else if (restarted) {
    empty.innerHTML = 'Daemon restarted. <button type="button" class="secondary" id="empty-reload">Reload page</button>';
    $('#empty-reload').onclick = () => window.location.reload();
  } else if (!online) {
    empty.textContent = 'Disconnected. Retrying the daemon connection…';
  } else if (!torrents.length) {
    empty.innerHTML = `No torrents yet. <button type="button" class="primary" id="empty-add">${icon('plus')}Add torrent</button><span class="empty-hint">Or drag and drop .torrent files anywhere on this page.</span>`;
    $('#empty-add').onclick = () => openAddDialog();
  } else {
    empty.textContent = 'No torrents match. Try another filter or search.';
  }
  $('#visible-count').textContent = `${rows.length} ${rows.length === 1 ? 'torrent' : 'torrents'} · ${selected.size} selected`;
  let selectedVisible = 0;
  for (const t of rows) if (selected.has(t.id)) selectedVisible++;
  $('#select-all').checked = rows.length > 0 && selectedVisible === rows.length;
  $('#select-all').indeterminate = selectedVisible > 0 && selectedVisible < rows.length;
  ['pause','resume','reannounce','remove'].forEach(a => $('#'+a+'-button').disabled = !online || busy || !selected.size);
  $('#recheck-button').disabled = !online || busy || !selected.size || allSelectedRemote;
  $('#add-button').disabled = !online || busy;
  $('#limits-button').disabled = !online || busy || !focused;
  $('#seeding-button').disabled = !online || busy || !focused;
  $('#seeding-form button[type="submit"]').disabled = !online || busy;
  $('#limits-form button[type="submit"]').disabled = !online || busy;
  $('#open-session-limits').disabled = !online || busy || !health?.bandwidth;
  $('#confirm-remove').disabled = busy || !online;
  $('#add-form button[type="submit"]').disabled = busy || !online;
  $('#download-stat').textContent = initialized ? rate(totalDown) : '—';
  $('#upload-stat').textContent = initialized ? rate(totalUp) : '—';
  $('#peers-stat').textContent = initialized ? totalPeers : '—';
  const capBadge = $('#session-cap-badge');
  const dlCap = health?.bandwidth?.download_limit || 0, ulCap = health?.bandwidth?.upload_limit || 0;
  if (dlCap > 0 || ulCap > 0) {
    const parts = [];
    if (dlCap > 0) parts.push(`↓ ${rate(dlCap)}`);
    if (ulCap > 0) parts.push(`↑ ${rate(ulCap)}`);
    capBadge.textContent = `Cap ${parts.join(' · ')}`;
    capBadge.hidden = false;
  } else {
    capBadge.hidden = true;
  }
  document.querySelectorAll('[data-sort]').forEach(button => {
    const active = button.dataset.sort === sortKey;
    button.closest('th').setAttribute('aria-sort', active ? (direction === 1 ? 'ascending' : 'descending') : 'none');
    button.querySelector('span').textContent = active ? (direction === 1 ? '↑' : '↓') : '';
  });
  renderDetail();
  if ($('#daemon-dialog').open) renderHealth();
}
const detailRow = (label,value) => `<div class="detail-row"><span>${esc(label)}</span><span>${typeof value === 'boolean' ? booleanValue(value) : esc(value)}</span></div>`;
function renderHealth() {
  let html = detailRow('Connected',online);
  if (health) {
    const network = health.network, mapping = health.port_mapping, logging = health.logging;
    const fmtAgo = secs => secs == null ? 'None since startup' : duration(secs * 1000) + ' ago';
    html += (!online ? telemetryNote('Disconnected. Showing the last daemon snapshot.') : '') + [
      ['Version',health.version], ['PID',health.pid],
      ['Running torrents',health.running], ['Accepting work',!health.admission_closed],
      ['TCP listener',network.tcp_listen || 'Not running'], ['UDP listener',network.udp_listen || 'Not running'],
      ['uTP enabled',network.utp_enabled], ['DHT enabled',network.dht_enabled],
      ['Inbound TCP peers',`${network.inbound_tcp.active} (${network.inbound_tcp.active_public} public)`],
      ['Last public TCP',fmtAgo(network.inbound_tcp.last_public_ago_secs)],
      ['Inbound uTP peers',`${network.inbound_utp.active} (${network.inbound_utp.active_public} public)`],
      ['Last public uTP',fmtAgo(network.inbound_utp.last_public_ago_secs)],
      ['Advertised port',health.advertised_port],
      ['Local discovery',!network.lsd.enabled ? 'Disabled' : network.lsd.active ? 'Listening' : 'Unavailable'],
      ['Port mapping',mapping.protocol ? (mapping.protocol === 'nat-pmp' ? 'Active (NAT-PMP)' : 'Active (UPnP)') : mapping.enabled ? 'Not established' : 'Disabled'],
    ].map(([label,value]) => detailRow(label,value)).join('');
    if (network.lsd.last_error) html += detailRow('LSD error', network.lsd.last_error);
    if (mapping.last_error) html += detailRow('Port mapping error', mapping.last_error);
    if (health.bandwidth) {
      html += detailRow('Session download cap',health.bandwidth.download_limit === 0 ? 'Unlimited' : rate(health.bandwidth.download_limit));
      html += detailRow('Session upload cap',health.bandwidth.upload_limit === 0 ? 'Unlimited' : rate(health.bandwidth.upload_limit));
    }
    if (logging) {
      const logText = !logging.file_enabled ? 'Disabled' : logging.write_failed ? `Write failed (${logging.events_dropped} dropped)` : logging.events_dropped ? `Active (${logging.events_dropped} dropped)` : 'Active';
      html += detailRow('Debug log', logText);
    }
    html += `<div class="detail-row"><span>Last updated</span><span id="health-updated">${esc(lastUpdated.toLocaleTimeString())}</span></div>`;
  } else html += telemetryNote('No daemon status received yet.');
  const updatedSpan = $('#health-updated');
  if (updatedSpan && $('#daemon-details').spillHTML && health) {
    updatedSpan.textContent = lastUpdated.toLocaleTimeString();
  }
  replaceContent($('#daemon-details'), html);
}
$('#daemon-button').onclick = () => { renderHealth(); $('#daemon-dialog').showModal(); };
$('#close-daemon').onclick = () => $('#daemon-dialog').close();
function renderDetail() {
  const hasDetail = focusedDetail && focusedDetail.id === focused;
  const t = hasDetail ? focusedDetail : torrentsById.get(focused);
  if (!t) { $('#inspector').hidden = true; return; }
  if (tab === 'overview') replaceContent($('#detail-body'), renderOverview(t));
  else if (tab === 'files') {
    if (t.metadata_pending) { replaceContent($('#detail-body'), telemetryNote('Awaiting metadata.')); return; }
    const page = currentFilePage();
    if (!page) {
      replaceContent($('#detail-body'), telemetryNote(fileError || (online ? 'Loading files…' : 'Disconnected. File details are unavailable.')));
      if (online && !fileError) void refreshFiles();
    } else {
      replaceContent($('#detail-body'), (fileError ? telemetryNote('File refresh failed: '+fileError) : '') +
        (!online ? telemetryNote('Disconnected. Showing last file snapshot.') : '') + renderFileManifest(page, pendingPriorities, fileFilter));
    }
  }
  else {
    if (!online) { replaceContent($('#detail-body'), telemetryNote('Disconnected. Live telemetry is unavailable.')); return; }
    if (!hasDetail) { replaceContent($('#detail-body'), telemetryNote('Loading telemetry…')); return; }
    replaceContent($('#detail-body'), tab === 'peers' ? renderPeerTelemetry(t) : renderSourceTelemetry(t));
  }
}
async function mutate(work, errorSelector = null) {
  if (busy || !online) return;
  busy = true; render();
  try { if (refreshPromise) await refreshPromise; await work(); }
  catch (error) {
    if (error.auth) { connection(false, error.message, true); }
    else if (errorSelector) showDialogError(errorSelector, error.message);
    else notify(error.message);
  }
  finally { busy = false; if (!restarted) { await refresh(); await refreshFiles(); } render(); }
}
async function action(op) {
  const ids = [...selected];
  await mutate(async () => {
    let count = 0;
    const errors = [];
    for (const id of ids) {
      try { await api(op,{id}); count++; }
      catch (e) { errors.push(`${torrentName(id)}: ${e.message}`); }
    }
    notify(`${count}/${ids.length} ${op} requests accepted.` + (errors.length ? ' '+errors.join('; ') : ''));
  });
}
$('#navigation').onclick = e => {
  const b = e.target.closest('[data-filter]');
  if (b) {
    filter = b.dataset.filter;
    localStorage.setItem('spill-filter', filter);
    pruneSelection();
    render();
  }
};
$('#search').oninput = e => {
  query = e.target.value;
  clearTimeout(searchTimer);
  searchTimer = setTimeout(() => { pruneSelection(); render(); }, 120);
};
$('thead').onclick = e => {
  const b = e.target.closest('[data-sort]');
  if (b) {
    direction = sortKey === b.dataset.sort ? -direction : 1;
    sortKey = b.dataset.sort;
    localStorage.setItem('spill-sort', sortKey);
    localStorage.setItem('spill-dir', String(direction));
    render();
  }
};
$('#select-all').onchange = e => { visible().forEach(t => e.target.checked ? selected.add(t.id) : selected.delete(t.id)); render(); };
$('#torrents').onclick = e => {
  const row = e.target.closest('tr'); if (!row) return;
  const id = row.dataset.id;
  if (e.target.matches('[data-check]')) {
    let changed = false;
    if (e.target.checked) {
      selected.add(id);
      if (focused !== id) { resetFiles(); resetDetail(); changed = true; }
      focused = id; $('#inspector').hidden = false;
    } else {
      selected.delete(id);
    }
    lastClickedId = id;
    render();
    if (changed) void refreshDetail();
    return;
  }
  const rows = visible().map(t => t.id);
  if (e.shiftKey && lastClickedId && rows.includes(lastClickedId)) {
    const a = rows.indexOf(lastClickedId), b = rows.indexOf(id);
    const [lo, hi] = a < b ? [a, b] : [b, a];
    for (let i = lo; i <= hi; i++) selected.add(rows[i]);
  } else if (e.ctrlKey || e.metaKey) {
    selected.has(id) ? selected.delete(id) : selected.add(id);
  } else {
    selected = new Set([id]);
  }
  lastClickedId = id;
  const changed = focused !== id;
  if (changed) { resetFiles(); resetDetail(); }
  focused = id; $('#inspector').hidden = false; render();
  if (changed) void refreshDetail();
};
$('#torrents').onkeydown = e => {
  if (!e.target.matches('tr')) return;
  if (['Enter',' '].includes(e.key)) { e.preventDefault(); e.target.click(); return; }
  if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
    e.preventDefault();
    const sibling = e.key === 'ArrowDown' ? e.target.nextElementSibling : e.target.previousElementSibling;
    if (sibling) { sibling.focus(); sibling.click(); }
  }
};
$('.tabs').onclick = e => {
  const b = e.target.closest('[data-tab]'); if (!b) return;
  tab = b.dataset.tab;
  fileError = '';
  if (tab === 'files') void refreshFiles(true);
  document.querySelectorAll('.tab').forEach(el => {
    el.classList.toggle('active',el === b);
    el.setAttribute('aria-selected',String(el === b));
    el.tabIndex = el === b ? 0 : -1;
  });
  $('#detail-body').setAttribute('aria-labelledby',b.id);
  renderDetail();
};
$('.tabs').onkeydown = e => {
  if (!['ArrowLeft','ArrowRight','Home','End'].includes(e.key)) return;
  e.preventDefault();
  const tabs = [...document.querySelectorAll('.tab')], index = tabs.indexOf(e.target);
  const next = e.key === 'Home' ? 0 : e.key === 'End' ? tabs.length-1 : (index+(e.key === 'ArrowRight' ? 1 : -1)+tabs.length)%tabs.length;
  tabs[next].focus(); tabs[next].click();
};
$('#detail-body').onclick = e => {
  const copy = e.target.closest('[data-copy]');
  if (copy) {
    copyText(copy.dataset.copy).then(() => {
      copy.textContent = 'Copied';
      setTimeout(() => { copy.textContent = 'Copy'; }, 1500);
    }).catch(() => notify('Could not copy to clipboard.'));
    return;
  }
  const bulk = e.target.closest('[data-file-bulk]');
  if (bulk && fileCache) {
    const target = bulk.dataset.fileBulk;
    for (const f of fileCache.files) {
      if (f.padding) continue;
      if (f.priority === target) pendingPriorities.delete(f.index);
      else pendingPriorities.set(f.index, target);
    }
    renderDetail();
    return;
  }
  if (e.target.closest('[data-file-discard]')) {
    pendingPriorities.clear();
    renderDetail();
    return;
  }
  if (e.target.closest('[data-file-save]') && focused && fileCache && pendingPriorities.size) {
    const id = focused;
    const patch = Object.fromEntries([...pendingPriorities.entries()].map(([k, v]) => [String(k), v]));
    void mutate(async () => {
      await api('set', {id, values: {file_priorities: patch}});
      pendingPriorities.clear();
      fileUpdated = 0;
      await refreshFiles(true);
      notify('File priorities saved. Active torrents restart after joined shutdown.');
    });
    return;
  }
  const button = e.target.closest('[data-file-page]');
  if (!button || !online || fileLoading) return;
  const page = currentFilePage();
  if (button.dataset.filePage === 'next' && page?.next_offset != null) {
    fileOffset = page.next_offset;
    renderDetail();
  } else if (button.dataset.filePage === 'previous') {
    fileOffset = Math.max(0, fileOffset - 100);
    renderDetail();
  } else if (button.dataset.filePage === 'refresh') {
    fileError = ''; fileUpdated = 0;
    void refreshFiles(true);
    renderDetail();
  }
};
$('#detail-body').onchange = e => {
  const select = e.target.closest('[data-file-priority]');
  if (select && fileCache) {
    const index = Number(select.dataset.filePriority);
    const saved = fileCache.files.find(f => f.index === index)?.priority;
    if (select.value === saved) pendingPriorities.delete(index);
    else pendingPriorities.set(index, select.value);
    renderDetail();
    return;
  }
  const source = e.target.closest('[data-source-setting]');
  if (source && focused) {
    const id = focused, key = source.dataset.sourceSetting, value = source.checked;
    source.checked = !value;
    void mutate(async () => {
      await api('set', {id, values: {[key]: value}});
      notify(`Updated ${key.replaceAll('_', ' ')} setting.`);
    });
  }
};
$('#detail-body').oninput = e => {
  const input = e.target.closest('[data-file-filter]');
  if (!input) return;
  fileFilter = input.value;
  fileOffset = 0;
  const cursor = input.selectionStart;
  renderDetail();
  const next = $('#detail-body [data-file-filter]');
  if (next) {
    next.focus({preventScroll:true});
    if (cursor != null) next.setSelectionRange(cursor, cursor);
  }
};
$('#close-detail').onclick = () => { focused = null; resetFiles(); resetDetail(); $('#inspector').hidden = true; };
['pause','resume','recheck','reannounce'].forEach(op => $('#'+op+'-button').onclick = () => action(op));
function syncAddStorage() {
  const remote = addDefaults.remote_storage && $('#use-remote').checked;
  $('#output').disabled = remote;
  $('#output-label').hidden = remote;
  $('#output').hidden = remote;
}
$('#use-remote').onchange = syncAddStorage;
function formatUploadLabel(files) {
  if (!files || !files.length) return 'Drop .torrent files here or choose files';
  return files.length === 1 ? files[0].name : `${files.length} .torrent files selected`;
}
function openAddDialog(droppedFiles = null) {
  $('#add-form').reset();
  showDialogError('#add-error', '');
  for (const [id,key] of [['allow-trackers','trackers'],['allow-dht','dht'],['allow-pex','pex'],['allow-web','web_seeds']]) {
    $('#'+id).checked = addDefaults.settings[key];
  }
  $('#remote-storage-option').hidden = !addDefaults.remote_storage;
  $('#use-remote').checked = false;
  syncAddStorage();
  $('#output').placeholder = addDefaults.download_dir ? `${addDefaults.download_dir} (daemon default)` : 'Daemon default (or absolute path)';
  $('#upload-label').textContent = formatUploadLabel(null);
  if (droppedFiles && droppedFiles.length) {
    const dt = new DataTransfer();
    for (const file of droppedFiles) dt.items.add(file);
    $('#torrent-file').files = dt.files;
    $('#upload-label').textContent = formatUploadLabel(dt.files);
  }
  if (!$('#add-dialog').open) $('#add-dialog').showModal();
}
$('#add-button').onclick = () => openAddDialog();
$('#cancel-add').onclick = () => $('#add-dialog').close();
$('#add-dialog').onclose = () => { $('#add-form').reset(); showDialogError('#add-error', ''); $('#upload-label').textContent = formatUploadLabel(null); };
$('#magnet').oninput = () => {
  if ($('#magnet').value.trim()) { $('#torrent-file').value = ''; $('#upload-label').textContent = formatUploadLabel(null); }
  showDialogError('#add-error', '');
};
$('#torrent-file').onchange = () => {
  const files = $('#torrent-file').files;
  if (files.length) { $('#magnet').value = ''; $('#upload-label').textContent = formatUploadLabel(files); }
  else $('#upload-label').textContent = formatUploadLabel(null);
  showDialogError('#add-error', '');
};
const uploadArea = $('#upload-area');
uploadArea.ondragover = e => { e.preventDefault(); uploadArea.classList.add('dragover'); };
uploadArea.ondragleave = () => uploadArea.classList.remove('dragover');
uploadArea.ondrop = e => {
  e.preventDefault(); uploadArea.classList.remove('dragover');
  const files = [...(e.dataTransfer?.files || [])];
  if (files.length) {
    const dt = new DataTransfer();
    for (const file of files) dt.items.add(file);
    $('#torrent-file').files = dt.files;
    $('#magnet').value = '';
    $('#upload-label').textContent = formatUploadLabel(dt.files);
    showDialogError('#add-error', '');
  }
};
let dragDepth = 0;
document.addEventListener('dragenter', e => {
  if (!e.dataTransfer?.types?.includes('Files') || $('#add-dialog').open) return;
  dragDepth++;
  $('#drop-overlay').hidden = false;
});
document.addEventListener('dragleave', () => {
  if (dragDepth > 0) dragDepth--;
  if (dragDepth === 0) $('#drop-overlay').hidden = true;
});
document.addEventListener('dragover', e => { if (e.dataTransfer?.types?.includes('Files')) e.preventDefault(); });
document.addEventListener('drop', e => {
  dragDepth = 0;
  $('#drop-overlay').hidden = true;
  if (uploadArea.contains(e.target)) return;
  const files = [...(e.dataTransfer?.files || [])].filter(f => f.name.toLowerCase().endsWith('.torrent'));
  if (!files.length) return;
  e.preventDefault();
  if (online && !busy) openAddDialog(files);
});
$('#add-form').onsubmit = e => {
  e.preventDefault();
  showDialogError('#add-error', '');
  const files = [...$('#torrent-file').files];
  const lines = $('#magnet').value.split(/\r?\n/).map(s => s.trim()).filter(Boolean);
  if (Boolean(files.length) === Boolean(lines.length)) {
    showDialogError('#add-error', 'Choose .torrent files, or enter magnet links / HTTP(S) torrent URLs.'); return;
  }
  for (const line of lines) {
    if (!/^magnet:/i.test(line) && !/^https?:\/\//i.test(line)) {
      showDialogError('#add-error', `Invalid entry (expected magnet: or http(s)://): ${line}`); return;
    }
  }
  const remote = addDefaults.remote_storage && $('#use-remote').checked;
  const output_dir = remote ? null : ($('#output').value.trim() || null);
  if (output_dir && !output_dir.startsWith('/')) { showDialogError('#add-error', 'Download location must be an absolute daemon-side path.'); return; }
  const paused = !$('#start-now').checked;
  const settings = {trackers:$('#allow-trackers').checked, dht:$('#allow-dht').checked,
    pex:$('#allow-pex').checked, web_seeds:$('#allow-web').checked};
  mutate(async () => {
    const added = [], errors = [];
    const submit = $('#add-form button[type="submit"]');
    submit.disabled = true;
    submit.textContent = !files.length && lines.some(l => /^https?:/i.test(l)) ? 'Downloading torrent…' : 'Adding…';
    try {
      if (files.length) {
        for (const file of files) {
          try {
            if (!file.size || file.size > 128*1024*1024) throw new Error('Torrent file must be nonempty and at most 128 MiB.');
            const options = new URLSearchParams();
            if (output_dir) options.set('output_dir',output_dir);
            if (remote) options.set('remote','true');
            options.set('paused',String(paused));
            options.set('settings',JSON.stringify(settings));
            const result = await request('/api/upload?'+options,file,true);
            added.push(result.id);
          } catch (err) {
            errors.push(`${file.name}: ${err.message}`);
          }
        }
      } else {
        for (const line of lines) {
          try {
            const magnet = /^magnet:/i.test(line);
            const result = await api('add',{[magnet ? 'magnet' : 'url']:line,output_dir,remote,paused,settings});
            added.push(result.id);
          } catch (err) {
            errors.push(`${line.slice(0, 48)}: ${err.message}`);
          }
        }
      }
    } finally {
      submit.disabled = false;
      submit.textContent = 'Add torrent';
    }
    if (!added.length) { showDialogError('#add-error', errors.join('; ')); return; }
    const lastId = added[added.length - 1];
    selected = new Set(added); focused = lastId; resetFiles(); resetDetail(); filter = 'all'; localStorage.setItem('spill-filter', 'all'); query = ''; $('#search').value = '';
    $('#inspector').hidden = false; $('#add-dialog').close();
    const total = files.length || lines.length;
    notify((added.length === 1 && total === 1 ? 'Torrent added.' : `${added.length}/${total} torrents added.`) + (errors.length ? ' '+errors.join('; ') : ''));
  }, '#add-error');
};
const rangeControls = [['seed-ratio',10],['seed-time',168]];
function syncRange(id, max) {
  const raw = $('#'+id).value;
  if (raw === '') return;
  const num = Number(raw);
  if (!Number.isFinite(num) || num < 0) return;
  const range = $('#'+id+'-range');
  range.max = Math.max(max, num);
  range.value = raw;
}
rangeControls.forEach(([id,max]) => {
  $('#'+id).oninput = () => syncRange(id,max);
  $('#'+id+'-range').oninput = e => $('#'+id).value = e.target.value;
});
let seedingId = null;
$('#seeding-button').onclick = () => {
  const t = torrentsById.get(focused);
  if (!t) return;
  seedingId = t.id;
  showDialogError('#seeding-error', '');
  $('#seed-ratio').value = trimNumber(t.settings.seed_ratio, 4);
  $('#seed-time').value = trimNumber(t.settings.seed_time/3600, 4);
  rangeControls.forEach(([id,max]) => syncRange(id,max));
  $('#seeding-dialog').showModal();
};
$('#cancel-seeding').onclick = () => $('#seeding-dialog').close();
$('#seeding-form').onsubmit = e => {
  e.preventDefault();
  showDialogError('#seeding-error', '');
  const id = seedingId, seed_ratio = Number($('#seed-ratio').value), hours = Number($('#seed-time').value);
  const seed_time = Math.round(hours*3600);
  if (!Number.isFinite(seed_ratio) || seed_ratio < 0 || !Number.isFinite(hours) || hours < 0 || !Number.isSafeInteger(seed_time)) {
    showDialogError('#seeding-error', 'Use a finite nonnegative ratio and hours that convert to a safe whole-second value.'); return;
  }
  mutate(async () => {
    await api('set', {id, values:{seed_ratio, seed_time}});
    $('#seeding-dialog').close(); notify('Seeding rules saved. Paused torrents stay paused until resumed.');
  }, '#seeding-error');
};
const limitFields = [['download_limit','#limit-down'],['upload_limit','#limit-up']];
const bytesPerMiB = 1024**2;
let limitsTarget = null;
function openLimits(torrent) {
  limitsTarget = torrent?.id ?? null;
  const current = torrent ? torrent.settings : health.bandwidth;
  $('#limits-title').textContent = torrent ? 'Torrent limits' : 'Session limits';
  $('#limits-scope').textContent = torrent ? torrent.name : 'Shared by all torrents · Resets on daemon restart';
  showDialogError('#limits-error', '');
  for (const [key,selector] of limitFields) {
    const input = $(selector);
    input.defaultValue = input.value = trimNumber(current[key]/bytesPerMiB, 4);
  }
  $('#limits-dialog').showModal();
}
$('#open-session-limits').onclick = () => openLimits();
$('#session-cap-badge').onclick = () => { if (online && !busy && health?.bandwidth) openLimits(); };
$('#limits-button').onclick = () => {
  const torrent = torrentsById.get(focused);
  if (torrent) openLimits(torrent);
};
$('#cancel-limits').onclick = () => $('#limits-dialog').close();
$('#limits-form').onsubmit = e => {
  e.preventDefault();
  const id = limitsTarget;
  showDialogError('#limits-error', '');
  const values = {};
  for (const [key,selector] of limitFields) {
    const input = $(selector);
    if (input.value === input.defaultValue) continue;
    const value = Math.round(input.valueAsNumber*bytesPerMiB);
    if (!Number.isSafeInteger(value) || value < 0 || (value === 0 && input.valueAsNumber !== 0)) {
      showDialogError('#limits-error', 'Enter 0 for unlimited, or a rate that rounds to at least 1 byte/s.'); return;
    }
    values[key] = value;
  }
  if (!Object.keys(values).length) { $('#limits-dialog').close(); return; }
  mutate(async () => {
    await (id ? api('set', {id,values}) : api('set_bandwidth', values));
    $('#limits-dialog').close();
    notify(id ? 'Torrent limits updated.' : 'Session limits updated until restart.');
  }, '#limits-error');
};
let removeIds = [];
function syncDeleteState() {
  const del = $('#delete-data').checked;
  $('#confirm-remove').textContent = del ? 'Remove and delete files' : 'Remove';
  $('#delete-data-label').classList.toggle('danger-label', del);
}
$('#delete-data').onchange = syncDeleteState;
$('#remove-button').onclick = () => {
  removeIds = [...selected];
  showDialogError('#remove-error', '');
  const shown = new Set(visible().map(t => t.id));
  let hidden = 0, allRemote = removeIds.length > 0;
  for (const id of removeIds) {
    if (!shown.has(id)) hidden++;
    const t = torrentsById.get(id);
    if (!t?.remote) allRemote = false;
  }
  $('#remove-description').textContent = `Remove ${removeIds.length} selected ${removeIds.length === 1 ? 'torrent' : 'torrents'}?${hidden ? ` ${hidden} are hidden by the current filter or search.` : ''} ${allRemote ? 'Remote S3 bucket objects are never deleted.' : 'Downloaded files are kept by default.'}`;
  const preview = removeIds.slice(0, 50).map(id => {
    const t = torrentsById.get(id);
    return `<li><strong>${esc(t?.name || id)}</strong><small>${esc(id)}${t?.remote ? ' · Remote S3' : ''}${shown.has(id) ? '' : ' · Hidden from current view'}</small></li>`;
  });
  if (removeIds.length > 50) preview.push(`<li><small>… and ${removeIds.length - 50} more</small></li>`);
  $('#remove-transfers').innerHTML = preview.join('');
  $('#delete-data').checked = false;
  $('#delete-data-label').hidden = allRemote;
  syncDeleteState();
  $('#remove-dialog').showModal();
};
$('#cancel-remove').onclick = () => $('#remove-dialog').close();
$('#confirm-remove').onclick = () => {
  const ids = [...removeIds], delete_payload = $('#delete-data').checked;
  mutate(async () => {
    let count = 0; const errors = [];
    for (const id of ids) {
      const t = torrentsById.get(id);
      try { await api('remove',{id,delete_payload: delete_payload && !t?.remote}); count++; }
      catch (e) { errors.push(`${torrentName(id)}: ${e.message}`); }
    }
    if (errors.length && count === 0) { showDialogError('#remove-error', errors.join('; ')); return; }
    $('#remove-dialog').close();
    notify(`${count}/${ids.length} removed; files ${delete_payload ? 'deleted (adopted files and remote S3 kept)' : 'kept'}.${errors.length ? ' '+errors.join('; ') : ''}`);
  }, '#remove-error');
};
const resizer = $('#detail-resizer');
function resize(height) {
  const max = Math.max(60, innerHeight-290), h = Math.max(60,Math.min(max,height));
  detailHeight = h;
  localStorage.setItem('spill-detail-height', String(Math.round(h)));
  $('#inspector').style.setProperty('--detail-height',h+'px');
  resizer.setAttribute('aria-valuenow',h); resizer.setAttribute('aria-valuemax',max);
}
let drag;
resizer.onpointerdown = e => { drag = {y:e.clientY,h:$('#detail-body').getBoundingClientRect().height}; resizer.setPointerCapture(e.pointerId); };
resizer.onpointermove = e => { if (drag) resize(drag.h+drag.y-e.clientY); };
resizer.onpointerup = resizer.onpointercancel = () => drag = null;
resizer.ondblclick = () => resize(245);
resizer.onkeydown = e => { if (['ArrowUp','ArrowDown'].includes(e.key)) { e.preventDefault(); resize(detailHeight+(e.key === 'ArrowUp' ? 10 : -10)); } };
window.addEventListener('resize', () => { if (!$('#inspector').hidden) resize(detailHeight); });
document.addEventListener('keydown', e => {
  if ($('dialog[open]')) return;
  if (e.key === '/' && !['INPUT','TEXTAREA'].includes(e.target.tagName)) { e.preventDefault(); $('#search').focus(); }
  else if (e.key === 'Escape') {
    if (document.activeElement === $('#search')) { query = ''; $('#search').value = ''; $('#search').blur(); pruneSelection(); render(); }
    else if (!$('#inspector').hidden) { focused = null; resetFiles(); resetDetail(); $('#inspector').hidden = true; }
  }
});
$('#server-address').textContent = window.location.host;
$('#server-address').title = window.location.origin;
resize(detailHeight); render(); poll();
