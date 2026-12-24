const DEFAULTS = {
  baseUrl: process.env.WARMY_BASE_URL || 'https://api.warmy.io',
  mode: process.env.WARMY_AUTH_MODE || 'bearer',
  apiKey: process.env.WARMY_API_KEY || '',
  holderUid: process.env.WARMY_HOLDER_UID || '',
  headerName: 'x-api-key',
  client: '',
  uid: '',
  senderTpl: 'info@{domain}',
  batchSize: 150,
  concurrency: 10,
  minDelayMs: 0,
  rpmLimit: 58,
  addMethod: 'PUT',
  addPath: '/api/v2/users_splits/{splitId}',
  addBody: '{"users_split":{"users_splits_senders_attributes":{items}}}',
  dlPath: '/api/v2/users_splits/{splitId}/seedlist_receivers?per_page=5000',
  sendersPath: '/api/v2/users_splits/{splitId}',
  sendersKey: '',
  remMethod: 'PUT',
  remPath: '/api/v2/users_splits/{splitId}',
  remBody: '{"users_split":{"users_splits_senders_attributes":{items}}}'
};

const sleep = ms => new Promise(r => setTimeout(r, ms));
const fill = (tpl, vars) => String(tpl || '').replace(/\{(\w+)\}/g, (m, k) => (vars[k] !== undefined ? vars[k] : m));
const csvCell = v => { const s = String(v == null ? '' : v); return /[",\r\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s; };
const isZipBytes = buf => buf && buf.length >= 2 && buf[0] === 0x50 && buf[1] === 0x4b;

async function mapPool(items, limit, fn) {
  if (!items.length) return;
  const n = Math.max(1, Math.min(limit || 1, items.length));
  let idx = 0;
  await Promise.all(Array.from({ length: n }, async () => {
    while (idx < items.length) {
      const i = idx++;
      await fn(items[i], i);
    }
  }));
}

function buildConfig(req, body = {}) {
  const h = req.headers || {};
  return {
    ...DEFAULTS,
    ...(body || {}),
    baseUrl: (body.baseUrl || h['x-warmy-base'] || DEFAULTS.baseUrl).trim().replace(/\/+$/, ''),
    mode: (body.mode || h['x-warmy-mode'] || DEFAULTS.mode).trim().toLowerCase(),
    apiKey: (body.apiKey || h['x-warmy-key'] || DEFAULTS.apiKey).trim(),
    holderUid: ((body.holderUid !== undefined ? body.holderUid : h['x-warmy-holder']) || DEFAULTS.holderUid).trim(),
    headerName: (body.headerName || h['x-warmy-header'] || DEFAULTS.headerName).trim(),
    client: ((body.client !== undefined ? body.client : h['x-warmy-client']) || DEFAULTS.client).trim(),
    uid: ((body.uid !== undefined ? body.uid : h['x-warmy-uid']) || DEFAULTS.uid).trim(),
    batchSize: Math.max(1, Math.min(500, +(body.batchSize || DEFAULTS.batchSize))),
    concurrency: Math.max(1, Math.min(16, +(body.concurrency || DEFAULTS.concurrency))),
    minDelayMs: Math.max(0, +(body.minDelayMs != null ? body.minDelayMs : DEFAULTS.minDelayMs)),
    addMethod: ((!body.addMethod || String(body.addMethod).toUpperCase() === 'PATCH') && (!body.addPath || String(body.addPath).includes('/users_splits/{splitId}'))) ? 'PUT' : String(body.addMethod).toUpperCase(),
    remMethod: ((!body.remMethod || String(body.remMethod).toUpperCase() === 'PATCH') && (!body.remPath || String(body.remPath).includes('/users_splits/{splitId}'))) ? 'PUT' : String(body.remMethod).toUpperCase(),
    dlPath: (!body.dlPath || String(body.dlPath).includes('/users_splits/{splitId}/download')) ? DEFAULTS.dlPath : String(body.dlPath).trim()
  };
}

function authHeaders(cfg, hasBody) {
  const h = { Accept: 'application/json, text/csv, */*' };
  if (hasBody) h['Content-Type'] = 'application/json';
  if (cfg.mode === 'bearer') {
    h['Authorization'] = 'Bearer ' + cfg.apiKey;
    if (cfg.holderUid) h['Holder-Uid'] = cfg.holderUid;
  } else if (cfg.mode === 'custom') {
    h[cfg.headerName || 'x-api-key'] = cfg.apiKey;
    if (cfg.holderUid) h['Holder-Uid'] = cfg.holderUid;
  } else {
    h['access-token'] = cfg.apiKey;
    if (cfg.client) h['client'] = cfg.client;
    if (cfg.uid) h['uid'] = cfg.uid;
    if (cfg.holderUid) h['holder-uid'] = cfg.holderUid;
  }
  return h;
}

async function warmyRequest(cfg, method, path, body, logs, opts = {}) {
  if (!cfg.apiKey) throw new Error('API key is not configured.');
  const url = path.startsWith('http') ? path : cfg.baseUrl + (path.startsWith('/') ? path : '/' + path);
  for (let attempt = 0; attempt < 4; attempt++) {
    if (opts.reqCounter) opts.reqCounter.count++;
    const res = await fetch(url, { method, headers: authHeaders(cfg, body != null), body: body != null ? body : undefined });
    const buf = new Uint8Array(await res.arrayBuffer());
    const ct = res.headers.get('content-type') || '';
    const isText = !isZipBytes(buf) && (!ct || /json|text|csv|xml|octet-stream/i.test(ct));
    const text = isText ? new TextDecoder().decode(buf) : '';
    logs.push(`${method} ${path} -> HTTP ${res.status} ${text ? text.slice(0, 400) : `[${buf.length} bytes]`}`);
    if (res.status === 429) {
      let wait = +res.headers.get('retry-after');
      if (!wait && text) { try { wait = +JSON.parse(text).retry_after; } catch {} }
      const waitSec = wait || 60;
      if (!opts.no429Sleep && waitSec <= 10 && attempt < 2) {
        await sleep(waitSec * 1000);
        continue;
      }
      const err429 = new Error(`HTTP 429: Warmy rate limit hit (wait ${waitSec}s)`);
      err429.is429 = true;
      err429.retryAfterSec = waitSec;
      throw err429;
    }
    if (!res.ok) throw new Error(`HTTP ${res.status}: ${(text || ct).slice(0, 180)}`);
    return { status: res.status, buf, text, ct };
  }
  throw new Error('Warmy rate limit persisted after retries.');
}

function parseLists(text) {
  const j = JSON.parse(text);
  const arr = Array.isArray(j) ? j : (j.users_splits || j.data || []);
  return arr.map(s => {
    const prov = String(s.provider || '').trim();
    const tier = String(s.tier || s.group_name || '').trim();
    const dev = String(s.device || s.platform || '').trim().toLowerCase() || (String(s.name || '').toLowerCase().includes('mobile') ? 'mobile' : 'desktop');
    const name = s.name || [prov, tier].filter(Boolean).join(' ') || ('List ' + s.id);
    const comb = (prov + ' ' + tier + ' ' + (s.group_name || '') + ' ' + name).toLowerCase();
    return {
      id: String(s.id),
      name,
      provider: prov.toLowerCase(),
      tier: tier.toLowerCase(),
      device: dev,
      updatedAt: String(s.last_updated || s.updated_at || s.created_at || ''),
      expiredAt: String(s.expired_at || ''),
      addedSendersAmount: s.added_senders_amount != null ? +s.added_senders_amount : null,
      isGmailPremium: comb.includes('gmail') && comb.includes('premium'),
      seedsAmount: s.seeds_amount != null ? +s.seeds_amount : null,
      capacity: s.possible_senders_amount != null ? +s.possible_senders_amount : null,
      senders: [],
      error: null
    };
  });
}

function matchesSplitFilter(l, fProv, fTier, fDev) {
  const prov = (l.provider || '').toLowerCase();
  const tier = (l.tier || '').toLowerCase();
  const name = (l.name || '').toLowerCase();
  const dev = (l.device || '').toLowerCase();
  if (fProv) {
    const fp = fProv.trim().toLowerCase();
    let ok = false;
    if (fp === 'google_workspace' || fp === 'gsuit' || fp === 'gsuite') ok = prov.includes('gsuit') || prov.includes('workspace') || name.includes('workspace');
    else if (fp === 'ms365' || fp === 'microsoft') ok = prov.includes('ms365') || prov.includes('microsoft') || prov.includes('365');
    else ok = prov === fp || prov.includes(fp) || name.includes(fp);
    if (!ok) return false;
  }
  if (fTier && !tier.includes(fTier.trim().toLowerCase()) && !name.includes(fTier.trim().toLowerCase())) return false;
  if (fDev && dev !== fDev.trim().toLowerCase()) return false;
  return true;
}

async function warmyWriteWithFallback(cfg, preferred, path, body, logs, opts = {}) {
  const m = String(preferred || 'PUT').toUpperCase();
  try {
    return await warmyRequest(cfg, m, path, body, logs, opts);
  } catch (e) {
    if ((/HTTP 40[45]/.test(e.message)) && (m === 'PUT' || m === 'PATCH')) {
      return await warmyRequest(cfg, m === 'PUT' ? 'PATCH' : 'PUT', path, body, logs, opts);
    }
    throw e;
  }
}

function isInactiveSender(x) {
  if (!x || typeof x !== 'object') return true;
  if (x._destroy === true || x.is_deleted === true || x.archived === true || x.active === false) return true;
  if (x.deleted_at) return true;
  const st = String(x.status || '').trim().toLowerCase();
  return st === 'deleted' || st === 'removed' || st === 'inactive' || st === 'archived';
}

function findSenders(j, key) {
  let items = [], seen = false;
  (function walk(o, k) {
    if (!o || typeof o !== 'object') return;
    if (Array.isArray(o)) {
      const hit = key ? k === key : /sender/i.test(k || '');
      if (hit && o.every(x => x && typeof x.email === 'string')) { seen = true; if (!items.length) items = o; return; }
      o.forEach(x => walk(x, k));
      return;
    }
    Object.keys(o).forEach(kk => walk(o[kk], kk));
  })(j, '');
  const map = new Map();
  items.forEach(x => {
    if (isInactiveSender(x)) return;
    const email = x.email.trim().toLowerCase();
    const cur = map.get(email);
    if (!cur || (cur.id == null && x.id != null)) {
      map.set(email, { id: x.id ?? null, email, domain: email.split('@')[1] || email });
    }
  });
  return { seen, items: [...map.values()] };
}

async function fetchSenders(cfg, lid, logs) {
  const r = await warmyRequest(cfg, 'GET', fill(cfg.sendersPath, { splitId: lid }), null, logs);
  const f = findSenders(JSON.parse(r.text), cfg.sendersKey);
  if (!f.seen) throw new Error('No senders found for list ' + lid);
  return f.items;
}

async function getOverview(cfg, extraIds, logs, opts = {}) {
  const indexOnly = !!opts.indexOnly;
  const forceFull = !!opts.forceFull;
  const targetSet = Array.isArray(opts.splitIds) && opts.splitIds.length ? new Set(opts.splitIds.map(String)) : null;
  const cacheMap = new Map(
    (Array.isArray(opts.cachedLists) ? opts.cachedLists : []).map(l => [String(l.id), l])
  );

  let lists;
  if (Array.isArray(opts.baseLists) && opts.baseLists.length) {
    lists = opts.baseLists.map(l => ({ ...l, senders: Array.isArray(l.senders) ? [...l.senders] : [] }));
  } else {
    const r = await warmyRequest(cfg, 'GET', '/api/v2/users_splits', null, logs);
    lists = parseLists(r.text);
  }
  (extraIds || []).forEach(id => {
    const c = String(id || '').trim();
    if (c && !lists.some(l => l.id === c)) lists.push({ id: c, name: 'List ' + c, provider: '', tier: '', device: 'desktop', updatedAt: '', expiredAt: '', addedSendersAmount: null, isGmailPremium: false, seedsAmount: null, capacity: null, senders: [], sendersLoaded: false, error: null });
  });

  if (!indexOnly) {
    const toFetch = [];
    lists.forEach(l => {
      if (l.sendersLoaded) return;
      const prev = cacheMap.get(l.id);
      if (!forceFull && l.addedSendersAmount === 0) {
        l.senders = [];
        l.sendersLoaded = true;
        return;
      }
      if (!forceFull && prev && prev.sendersLoaded && l.updatedAt && prev.updatedAt === l.updatedAt &&
          (l.addedSendersAmount == null || l.addedSendersAmount === (prev.senders || []).length)) {
        l.senders = [...(prev.senders || [])];
        l.sendersLoaded = true;
        return;
      }
      if (targetSet && !targetSet.has(l.id)) {
        if (prev && prev.sendersLoaded) {
          l.senders = [...(prev.senders || [])];
          l.sendersLoaded = true;
        }
        return;
      }
      toFetch.push(l);
    });
    await mapPool(toFetch, cfg.concurrency, async l => {
      try { l.senders = await fetchSenders(cfg, l.id, logs); l.sendersLoaded = true; } catch (e) { l.error = e.message; }
    });
  }
  return buildOverviewPayload(lists, logs, cfg);
}

function buildOverviewPayload(lists, logs, cfg) {
  const byDom = new Map();
  let totalSenders = 0, totalSlots = 0, fullSlots = 0, openSlots = 0, preAddedLists = 0, syncedCount = 0;
  const listPayloads = lists.map(l => {
    const senders = Array.isArray(l.senders) ? l.senders : [];
    const used = l.sendersLoaded ? senders.length : (l.addedSendersAmount != null ? l.addedSendersAmount : senders.length);
    if (l.sendersLoaded) syncedCount++;
    if (used > 0) preAddedLists++;
    totalSenders += senders.length;
    const cap = l.capacity != null ? l.capacity : 1;
    if (l.capacity != null || lists.length > 10) {
      totalSlots += cap;
      if (used >= cap) fullSlots += cap;
      else openSlots += Math.max(0, cap - used);
    }
    const domSet = new Set();
    senders.forEach(s => {
      domSet.add(s.domain);
      if (!byDom.has(s.domain)) byDom.set(s.domain, []);
      byDom.get(s.domain).push({
        id: s.id, email: s.email, listId: l.id, listName: l.name,
        provider: l.provider, tier: l.tier, device: l.device,
        seedsAmount: l.seedsAmount, updatedAt: l.updatedAt
      });
    });
    return {
      ...l,
      senders,
      connectedCount: used,
      connectedDomains: domSet.size,
      slotsLeft: l.capacity != null ? Math.max(0, l.capacity - used) : null
    };
  });
  const domains = [...byDom.entries()]
    .sort((a, b) => b[1].length - a[1].length || a[0].localeCompare(b[0]))
    .map(([domain, senders]) => {
      const perListCounts = {};
      const listNames = new Set();
      const uniqEmails = new Set();
      senders.forEach(x => {
        perListCounts[x.listId] = (perListCounts[x.listId] || 0) + 1;
        if (x.listName) listNames.add(x.listName);
        uniqEmails.add(x.email);
      });
      return {
        domain,
        totalSenders: senders.length,
        uniqueSenders: uniqEmails.size,
        perListCounts,
        listNames: [...listNames],
        senders
      };
    });
  return {
    lists: listPayloads,
    domains,
    summary: {
      totalLists: lists.length,
      syncedCount,
      preAddedLists,
      totalDomains: domains.length,
      totalSenders,
      totalSlots,
      fullSlots,
      openSlots,
      gmailPremiumLists: lists.filter(l => l.isGmailPremium).map(l => l.id)
    },
    logs
  };
}

function parseDomains(rawText, tpl) {
  const toks = String(rawText || '').toLowerCase().split(/[\s,;]+/).filter(Boolean);
  const domRx = /^[a-z0-9-]+(\.[a-z0-9-]+)+$/;
  const entries = [], invalid = [];
  const copyCounts = {};
  let lastDom = null, lastExplicit = '';
  const senderFor = (dom, k) => {
    const s = tpl || 'info@{domain}';
    if (s.includes('{n}')) return fill(s, { domain: dom, n: k }).toLowerCase();
    return fill(s, { domain: dom }).toLowerCase();
  };
  const appendCopies = (d, count, explicitEmail) => {
    if (count < 1 || count > 500) { invalid.push(`${d} x${count}`); return; }
    for (let k = 0; k < count; k++) {
      const c = (copyCounts[d] || 0) + 1;
      copyCounts[d] = c;
      const sender = explicitEmail || senderFor(d, c);
      entries.push({ key: c === 1 ? d : `${d}#${c}`, domain: d, copyIndex: c, sender });
    }
  };
  for (let i = 0; i < toks.length; i++) {
    let t = toks[i], m, n = 1;
    if (lastDom && (m = t.match(/^(?:[x×*])?(\d+)$/))) {
      const total = +m[1];
      if (total < 1 || total > 500) invalid.push(`${lastDom} x${total}`);
      else if (total > 1) appendCopies(lastDom, total - 1, lastExplicit);
      lastDom = null;
      continue;
    }
    if (lastDom && /^[x×*]$/.test(t) && /^\d+$/.test(toks[i + 1] || '')) {
      const total = +toks[++i];
      if (total < 1 || total > 500) invalid.push(`${lastDom} x${total}`);
      else if (total > 1) appendCopies(lastDom, total - 1, lastExplicit);
      lastDom = null;
      continue;
    }
    if ((m = t.match(/^((?:[a-z0-9._%+-]+@)?[a-z0-9.-]+?\.[a-z-]{2,}?)[x×*:](\d+)$/))) { t = m[1]; n = +m[2]; }
    let explicitEmail = '';
    if (t.includes('@') && !t.startsWith('http')) {
      const parts = t.split('@');
      if (parts.length === 2 && parts[0] && domRx.test(parts[1].replace(/\.$/, ''))) {
        explicitEmail = parts[0] + '@' + parts[1].replace(/\.$/, '');
      }
    }
    t = t.replace(/^https?:\/\//, '').replace(/^.*@/, '').split('/')[0].replace(/\.$/, '');
    if (!domRx.test(t)) { invalid.push(t); lastDom = null; lastExplicit = ''; continue; }
    lastDom = t;
    lastExplicit = explicitEmail;
    appendCopies(t, n, explicitEmail);
  }
  return { entries, invalid };
}

function makeZip(files) {
  const te = new TextEncoder(), out = [], cen = [];
  let off = 0;
  const tbl = [];
  for (let n = 0; n < 256; n++) { let c = n; for (let k = 0; k < 8; k++) c = (c & 1) ? 0xEDB88320 ^ (c >>> 1) : c >>> 1; tbl[n] = c >>> 0; }
  const crc32 = u => { let r = -1; for (let i = 0; i < u.length; i++) r = (r >>> 8) ^ tbl[(r ^ u[i]) & 255]; return (r ^ -1) >>> 0; };
  const u16 = n => [n & 255, (n >> 8) & 255], u32 = n => [n & 255, (n >> 8) & 255, (n >> 16) & 255, (n >>> 24) & 255];
  files.forEach(f => {
    const nm = te.encode(f.name), c = crc32(f.data), sz = f.data.length, common = [...u32(c), ...u32(sz), ...u32(sz), ...u16(nm.length)];
    out.push(new Uint8Array([0x50, 0x4b, 3, 4, 20, 0, 0, 8, 0, 0, 0, 0, 0x21, 0, ...common, 0, 0]), nm, f.data);
    cen.push(new Uint8Array([0x50, 0x4b, 1, 2, 20, 0, 20, 0, 0, 8, 0, 0, 0, 0, 0x21, 0, ...common, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, ...u32(off)]), nm);
    off += 30 + nm.length + sz;
  });
  const cs = cen.reduce((n, p) => n + p.length, 0);
  const end = new Uint8Array([0x50, 0x4b, 5, 6, 0, 0, 0, 0, ...u16(files.length), ...u16(files.length), ...u32(cs), ...u32(off), 0, 0]);
  const total = out.reduce((n, p) => n + p.length, 0) + cs + end.length;
  const res = new Uint8Array(total);
  let pos = 0;
  [...out, ...cen, end].forEach(p => { res.set(p, pos); pos += p.length; });
  return res;
}

export default async function handler(req, res) {
  const logs = [];
  try {
    const url = new URL(req.url, 'http://localhost');
    const route = '/' + (url.searchParams.get('route') || url.pathname.replace(/^\/api\/?/, '')).replace(/^\/+/, '');
    const body = (req.method === 'POST' || req.method === 'PATCH' || req.method === 'PUT')
      ? (typeof req.body === 'string' ? JSON.parse(req.body || '{}') : (req.body || {}))
      : {};
    const cfg = buildConfig(req, body);

    if (route === '/health') return res.status(200).json({ ok: true, runtime: 'vercel-serverless', version: '1.2.0' });
    if (route === '/rate-limit-status') return res.status(200).json({ used: 0, limit: cfg.rpmLimit || 50, free: cfg.rpmLimit || 50, queued: 0, paused: false, nextQueueSec: 0 });
    if (route === '/history') return res.status(200).json({ activities: [], batches: [] });
    if (route === '/processes/active') return res.status(200).json({ active: [], rateLimit: { used: 0, limit: cfg.rpmLimit || 50, free: cfg.rpmLimit || 50 }, history: { activities: [], batches: [] } });

    if (route === '/config') {
      if (req.method === 'POST' && body.verify) await warmyRequest(cfg, 'GET', '/api/v2/users_splits', null, logs);
      const preview = cfg.apiKey ? '*'.repeat(Math.min(8, Math.max(0, cfg.apiKey.length - 4))) + cfg.apiKey.slice(-4) : '';
      return res.status(200).json({
        ...cfg,
        apiKey: undefined,
        hasKey: !!cfg.apiKey,
        keyPreview: preview,
        runtime: 'vercel-serverless',
        rateLimit: { used: 0, limit: cfg.rpmLimit || 58, free: cfg.rpmLimit || 58, queued: 0, paused: false, nextQueueSec: 0 },
        ok: true,
        logs
      });
    }

    if (route === '/logout') return res.status(200).json({ ok: true });

    if (route === '/warmy/overview' || route === '/jobs/sync') {
      const extraIds = (body.extraIds || (url.searchParams.get('extraIds') || '').split(/[\s,;]+/)).filter(Boolean);
      const indexOnly = !!(body.indexOnly || url.searchParams.get('indexOnly') === '1');
      const overview = await getOverview(cfg, extraIds, logs, {
        indexOnly,
        forceFull: !!body.forceFull,
        splitIds: body.splitIds || [],
        cachedLists: body.cachedLists || []
      });
      return res.status(200).json(route === '/jobs/sync' ? { status: 'done', overview, logs } : overview);
    }

    if (route === '/warmy/domains/add' || route === '/jobs/add') {
      const tStart = Date.now();
      const assignments = Array.isArray(body.assignments) ? body.assignments : null;
      const statuses = {}, errors = {}, tasks = [], entries = [];
      let invalid = [], splitIds = (body.splitIds || []).map(String);
      let baseLists = Array.isArray(body.cachedLists) ? body.cachedLists.map(l => ({ ...l, id: String(l.id), senders: [...(l.senders || [])] })) : [];

      if (assignments && assignments.length) {
        const byLid = new Map();
        assignments.forEach((a, idx) => {
          const lid = String(a.splitId || '').trim();
          const sender = String(a.sender || '').trim().toLowerCase();
          const domain = String(a.domain || sender.split('@')[1] || '').trim().toLowerCase();
          if (!lid || !sender || !domain) return;
          const e = { key: a.key || `${domain}#${idx + 1}`, domain, copyIndex: idx + 1, sender };
          entries.push(e);
          if (!byLid.has(lid)) byLid.set(lid, []);
          byLid.get(lid).push(e);
        });
        if (!entries.length) throw new Error('No valid assignments provided.');
        splitIds = [...byLid.keys()];
        for (const [lid, arr] of byLid.entries()) tasks.push({ lid, chunk: arr });
      } else {
        const domainText = body.domainText || (body.domains || []).join('\n');
        const parsed = parseDomains(domainText, cfg.senderTpl);
        entries.push(...parsed.entries);
        invalid = parsed.invalid;
        if (!entries.length) throw new Error('No valid domains provided.');

        const isBatch = cfg.addBody.includes('{items}');
        const step = isBatch ? cfg.batchSize : 1;

        if (body.autoAssignOpen) {
          const idxResp = await warmyRequest(cfg, 'GET', '/api/v2/users_splits', null, logs);
          baseLists = parseLists(idxResp.text);
          const filtered = baseLists
            .filter(l => (!l.expiredAt || Date.parse(l.expiredAt) > Date.now()) && matchesSplitFilter(l, body.provider, body.tier, body.device))
            .sort((a, b) => (+a.id || 0) - (+b.id || 0));
          const q = [...entries];
          const chosenIds = [];
          const recentMap = (body.recentSplits && typeof body.recentSplits === 'object') ? body.recentSplits : {};
          for (const l of filtered) {
            if (!q.length) break;
            const cap = l.capacity != null ? l.capacity : 1;
            const serverUsed = l.addedSendersAmount != null ? l.addedSendersAmount : (l.senders || []).length;
            const used = Math.max(serverUsed, Number(recentMap[l.id]) || 0);
            const free = Math.max(0, cap - used);
            if (free <= 0) continue;
            const chunk = q.splice(0, free);
            chosenIds.push(l.id);
            tasks.push({ lid: l.id, chunk });
          }
          q.forEach(e => { statuses[`none::${e.key}`] = 'failed'; errors[`none::${e.key}`] = 'No open Warmy split slots left.'; });
          if (!chosenIds.length) throw new Error('No open split slots available matching the selected filters.');
          splitIds = chosenIds;
        } else {
          if (!splitIds.length) throw new Error('Select at least one seed list.');
          const existing = {};
          if (body.skipConnected !== false) {
            const cacheMap = new Map(baseLists.map(l => [l.id, l]));
            await mapPool(splitIds, cfg.concurrency, async lid => {
              const cached = cacheMap.get(lid);
              if (cached && cached.sendersLoaded) {
                existing[lid] = new Set((cached.senders || []).map(s => s.email));
                return;
              }
              try { existing[lid] = new Set((await fetchSenders(cfg, lid, logs)).map(s => s.email)); } catch { existing[lid] = new Set(); }
            });
          }
          splitIds.forEach(lid => {
            const toAdd = [];
            entries.forEach(e => {
              if (existing[lid]?.has(e.sender)) statuses[`${lid}::${e.key}`] = 'skipped';
              else toAdd.push(e);
            });
            for (let i = 0; i < toAdd.length; i += step) tasks.push({ lid, chunk: toAdd.slice(i, i + step) });
          });
        }
      }

      const isBatch = cfg.addBody.includes('{items}');
      const listMap = new Map(baseLists.map(l => [l.id, l]));
      const reqCounter = { count: 0 };
      const reqOpts = { reqCounter, no429Sleep: !!(assignments && assignments.length) };
      let rateLimitedSec = 0;

      const addChunk = async (lid, chunk) => {
        if (rateLimitedSec > 0) {
          chunk.forEach(e => { statuses[`${lid}::${e.key}`] = 'rate_limited'; errors[`${lid}::${e.key}`] = `Warmy rate limit (${rateLimitedSec}s)`; });
          return;
        }
        try {
          if (!isBatch) {
            const e = chunk[0];
            const v = { splitId: lid, domain: e.domain, sender: e.sender };
            await warmyWriteWithFallback(cfg, cfg.addMethod, fill(cfg.addPath, v), fill(cfg.addBody, v), logs, reqOpts);
          } else {
            const payload = JSON.stringify(chunk.map(e => ({ email: e.sender, _destroy: false })));
            await warmyWriteWithFallback(cfg, cfg.addMethod, fill(cfg.addPath, { splitId: lid }), fill(cfg.addBody, { splitId: lid, items: payload }), logs, reqOpts);
          }
          chunk.forEach(e => { statuses[`${lid}::${e.key}`] = 'added'; });
          const target = listMap.get(lid);
          if (target) {
            target.senders = target.senders || [];
            chunk.forEach(c => {
              if (!target.senders.some(s => s.email === c.sender)) target.senders.push({ id: null, email: c.sender, domain: c.domain });
            });
            target.sendersLoaded = true;
            target.addedSendersAmount = target.senders.length;
          }
        } catch (err) {
          if (err.is429 || /HTTP 429/i.test(err.message)) {
            rateLimitedSec = Math.max(rateLimitedSec, err.retryAfterSec || 60);
            chunk.forEach(e => {
              statuses[`${lid}::${e.key}`] = 'rate_limited';
              errors[`${lid}::${e.key}`] = err.message;
            });
            return;
          }
          if (chunk.length > 1) {
            const mid = Math.ceil(chunk.length / 2);
            await addChunk(lid, chunk.slice(0, mid));
            await addChunk(lid, chunk.slice(mid));
          } else {
            statuses[`${lid}::${chunk[0].key}`] = 'failed';
            errors[`${lid}::${chunk[0].key}`] = err.message;
          }
        }
      };

      const poolLimit = (assignments && assignments.length) ? Math.min(4, Math.max(1, cfg.concurrency || 4)) : cfg.concurrency;
      await mapPool(tasks, poolLimit, t => addChunk(t.lid, t.chunk));
      const entryByKey = new Map(entries.map(x => [x.key, x]));
      const results = [];
      Object.keys(statuses).forEach(k => {
        const sep = k.indexOf('::');
        const lid = sep >= 0 ? k.slice(0, sep) : '';
        const ek = sep >= 0 ? k.slice(sep + 2) : k;
        const entry = entryByKey.get(ek);
        if (entry) results.push({ listId: lid, domain: entry.domain, key: entry.key, sender: entry.sender, status: statuses[k], error: errors[k] || '' });
      });
      const overview = (!body.lightweight && baseLists.length) ? buildOverviewPayload(baseLists, logs, cfg) : null;
      const elapsedMs = Math.max(1, Date.now() - tStart);
      const outPayload = {
        added: results.filter(r => r.status === 'added').length,
        skipped: results.filter(r => r.status === 'skipped').length,
        failed: results.filter(r => r.status === 'failed').length,
        rateLimited: rateLimitedSec > 0,
        retryAfterSec: rateLimitedSec,
        apiReqsMade: reqCounter.count,
        invalid, results, overview, logs
      };
      return res.status(200).json(route === '/jobs/add' ? { status: 'done', result: outPayload, overview, elapsedMs, logs } : outPayload);
    }

    if (route === '/warmy/domains/remove' || route === '/jobs/remove') {
      const tStart = Date.now();
      let baseLists = Array.isArray(body.cachedLists) ? body.cachedLists.map(l => ({ ...l, id: String(l.id), senders: [...(l.senders || [])] })) : [];
      let targets = (body.items || []).map(x => ({ listId: String(x.listId), id: x.id ?? null, email: String(x.email || '').toLowerCase() })).filter(x => x.listId && x.email);
      if (!targets.length && (body.domains || []).length) {
        const domSet = new Set(body.domains.map(d => d.toLowerCase()));
        const filter = (body.splitIds || []).length ? new Set(body.splitIds.map(String)) : null;
        if (!baseLists.length) {
          const ov = await getOverview(cfg, body.extraIds || [], logs);
          baseLists = ov.lists;
        }
        baseLists.filter(l => !filter || filter.has(l.id)).forEach(l => {
          (l.senders || []).filter(s => domSet.has(s.domain)).forEach(s => targets.push({ listId: l.id, id: s.id, email: s.email }));
        });
      }
      const byList = new Map();
      targets.forEach(t => { if (!byList.has(t.listId)) byList.set(t.listId, []); byList.get(t.listId).push(t); });
      const batchSz = Math.max(10, Math.min(100, cfg.batchSize * 2));
      const chunks = [];
      for (const [lid, arr] of byList.entries()) {
        for (let i = 0; i < arr.length; i += batchSz) chunks.push({ lid, chunk: arr.slice(i, i + batchSz) });
      }
      let failed = 0; const errList = [];
      const listMap = new Map(baseLists.map(l => [l.id, l]));
      await mapPool(chunks, cfg.concurrency, async ({ lid, chunk }) => {
        try {
          const itemsJson = JSON.stringify(chunk.map(x => ({ id: x.id, email: x.email, _destroy: true })));
          await warmyWriteWithFallback(cfg, cfg.remMethod, fill(cfg.remPath, { splitId: lid }), fill(cfg.remBody, { splitId: lid, items: itemsJson }), logs);
          const lObj = listMap.get(lid);
          if (lObj) {
            const remSet = new Set(chunk.map(x => x.email));
            lObj.senders = (lObj.senders || []).filter(s => !remSet.has(String(s.email).toLowerCase()));
            lObj.addedSendersAmount = lObj.senders.length;
          }
        } catch (e) { failed += chunk.length; errList.push(e.message); }
      });
      const overview = (!body.lightweight && baseLists.length) ? buildOverviewPayload(baseLists, logs, cfg) : null;
      const elapsedMs = Math.max(1, Date.now() - tStart);
      const outPayload = { removed: Math.max(0, targets.length - failed), failed, errors: errList, overview, logs };
      return res.status(200).json(route === '/jobs/remove' ? { status: 'done', result: outPayload, overview, elapsedMs, logs } : outPayload);
    }

    if (route === '/jobs/download') {
      return res.status(200).json({ status: 'done', result: { directDownload: true }, logs });
    }

    if (route === '/warmy/seeds/download') {
      const hasCached = Array.isArray(body.cachedLists) && body.cachedLists.length > 0;
      const ov = hasCached ? { lists: body.cachedLists.map(l => ({
        id: String(l.id),
        name: l.name || ('List ' + l.id),
        senders: Array.isArray(l.senders) ? l.senders : []
      })) } : await getOverview(cfg, [], logs);
      const listMap = new Map(ov.lists.map(l => [l.id, l]));
      const rawTargets = (body.splitIds || []).length ? [...new Set(body.splitIds.map(String))] : ov.lists.map(l => l.id);
      const targetIds = rawTargets.sort((a, b) => (+a || 0) - (+b || 0));
      const domFilter = (body.domains || []).length ? new Set(body.domains.map(d => d.toLowerCase())) : null;
      const exclude = new Set(ov.lists.flatMap(l => (l.senders || []).map(s => String(s.email || '').toLowerCase())));
      const parseReceiversPayload = text => {
        let nextPage = null;
        const recs = [];
        const seen = new Set();
        const addRec = (em, fn) => {
          const email = String(em || '').trim();
          if (!email || !/[\w.+-]+@[\w-]+(?:\.[\w-]+)+/.test(email)) return;
          const lc = email.toLowerCase();
          if (exclude.has(lc) || seen.has(lc)) return;
          seen.add(lc);
          recs.push({ email, from_name: String(fn == null ? '' : fn).trim() });
        };
        const t = String(text || '').trim();
        if (t.startsWith('{') || t.startsWith('[')) {
          try {
            const j = JSON.parse(t);
            const pg = j && j.pagination;
            if (pg) {
              if (pg.next_page && +pg.next_page > 1) nextPage = +pg.next_page;
              else if (pg.current_page && pg.total_pages && +pg.current_page < +pg.total_pages) nextPage = +pg.current_page + 1;
            }
            const arr = Array.isArray(j) ? j : (j.items || j.receivers || j.seedlist_receivers || j.data || j.seed_emails || []);
            if (Array.isArray(arr)) {
              arr.forEach(item => {
                if (typeof item === 'string') addRec(item, '');
                else if (item && typeof item === 'object') addRec(item.email, item.from_name ?? item.fromName ?? item.name ?? '');
              });
              return { recs, nextPage };
            }
          } catch {}
        }
        (t.match(/[\w.+-]+@[\w-]+(?:\.[\w-]+)+/g) || []).forEach(e => addRec(e, ''));
        return { recs, nextPage };
      };
      const receiversByList = {};
      const errList = [];
      let succeededSplits = 0;
      await mapPool(targetIds, cfg.concurrency, async lid => {
        const l = listMap.get(lid);
        const s0 = l?.senders?.[0];
        let basePath = fill(cfg.dlPath, { splitId: lid, format: 'csv', domain: s0?.domain || '', sender: s0?.email || '' });
        try {
          const combined = [];
          const seen = new Set();
          let page = 1;
          while (page <= 25) {
            const reqPath = page === 1 ? basePath : (/[?&]page=\d+/.test(basePath) ? basePath.replace(/([?&])page=\d+/, `$1page=${page}`) : `${basePath}${basePath.includes('?') ? '&' : '?'}page=${page}`);
            let r;
            try {
              r = await warmyRequest(cfg, 'GET', reqPath, null, logs);
            } catch (e) {
              if (page === 1 && /HTTP 404/.test(e.message) && basePath.includes('seedlist_receivers')) {
                basePath = `/api/v2/users_splits/${lid}/seedlist_emails?per_page=5000`;
                r = await warmyRequest(cfg, 'GET', basePath, null, logs);
              } else throw e;
            }
            const { recs, nextPage } = parseReceiversPayload(r.text);
            recs.forEach(x => { if (!seen.has(x.email.toLowerCase())) { seen.add(x.email.toLowerCase()); combined.push(x); } });
            if (!nextPage || nextPage <= page || !recs.length) break;
            page = nextPage;
          }
          receiversByList[lid] = combined;
          succeededSplits++;
        } catch (e) {
          errList.push(`Split #${lid}: ${e.message}`);
        }
      });
      if (targetIds.length && succeededSplits === 0 && errList.length) {
        throw new Error(errList[0]);
      }
      const fmt = (body.format || 'csv').toLowerCase();
      if (fmt === 'json_chunks') {
        return res.status(200).json({
          receiversByList,
          failedCount: errList.length,
          failedErrors: errList,
          logs
        });
      }
      res.setHeader('Access-Control-Expose-Headers', 'Content-Disposition');
      if (fmt === 'zip') {
        const files = [];
        const usedNames = new Set();
        const domCopySeq = new Map();
        let fileSeq = 0;
        const enc = new TextEncoder();
        targetIds.forEach(lid => {
          const recs = receiversByList[lid];
          if (!recs) return;
          const l = listMap.get(lid) || { name: 'List ' + lid, senders: [] };
          const senders = domFilter ? (l.senders || []).filter(s => domFilter.has(s.domain)) : (l.senders || []);
          const csvBytes = () => {
            const lines = ['email,from_name'];
            recs.forEach(r => lines.push([r.email, r.from_name].map(csvCell).join(',')));
            return enc.encode(lines.join('\r\n') + '\r\n');
          };
          if (!senders.length) {
            if (domFilter) return;
            fileSeq++;
            const fName = `Seed ${String(fileSeq).padStart(2, '0')}_split-${lid}.csv`;
            if (!usedNames.has(fName)) { usedNames.add(fName); files.push({ name: fName, data: csvBytes() }); }
            return;
          }
          const dataBytes = csvBytes();
          senders.forEach(s => {
            fileSeq++;
            const n = (domCopySeq.get(s.domain) || 0) + 1;
            domCopySeq.set(s.domain, n);
            const domSlug = String(s.domain || '').split('.')[0] || lid;
            let fName = `Seed ${String(fileSeq).padStart(2, '0')}_${domSlug} (${n}).csv`;
            if (usedNames.has(fName)) {
              fName = `Seed ${String(fileSeq).padStart(2, '0')}_${domSlug} (${lid}).csv`;
              let k = 1;
              while (usedNames.has(fName)) { k++; fName = `Seed ${String(fileSeq).padStart(2, '0')}_${domSlug} (${lid}_${k}).csv`; }
            }
            usedNames.add(fName);
            files.push({ name: fName, data: dataBytes });
          });
        });
        const todayStr = new Date().toISOString().slice(0, 10);
        res.setHeader('Content-Type', 'application/zip');
        res.setHeader('Content-Disposition', `attachment; filename="Warmy-Seeds-${todayStr}.zip"`);
        return res.status(200).send(Buffer.from(makeZip(files)));
      }
      if (fmt === 'seed_csv') {
        const firstLid = targetIds.find(id => receiversByList[id]) || targetIds[0] || '';
        const l0 = listMap.get(firstLid) || { senders: [] };
        const s0 = domFilter ? (l0.senders || []).filter(s => domFilter.has(s.domain))[0] : (l0.senders || [])[0];
        const domSlug = s0 ? s0.domain.split('.')[0] : ((body.domains && body.domains[0] ? String(body.domains[0]).split('.')[0] : '') || `split-${firstLid}`);
        const lines = ['email,from_name'];
        targetIds.forEach(lid => (receiversByList[lid] || []).forEach(r => lines.push([r.email, r.from_name].map(csvCell).join(','))));
        res.setHeader('Content-Type', 'text/csv; charset=utf-8');
        res.setHeader('Content-Disposition', `attachment; filename="Seed 01_${domSlug} (1).csv"`);
        return res.status(200).send(lines.join('\r\n') + '\r\n');
      }
      if (fmt === 'one_to_one') {
        const lines = ['domain,sender,seed list,seed,from_name'];
        targetIds.forEach(lid => {
          const l = listMap.get(lid) || { name: 'List ' + lid, senders: [] };
          const senders = domFilter ? (l.senders || []).filter(s => domFilter.has(s.domain)) : (l.senders || []);
          const seeds = receiversByList[lid] || [];
          if (!seeds.length) return;
          senders.forEach((s, idx) => {
            const r = seeds[idx % seeds.length];
            lines.push([s.domain, s.email, l.name, r.email, r.from_name].map(csvCell).join(','));
          });
        });
        res.setHeader('Content-Type', 'text/csv; charset=utf-8');
        res.setHeader('Content-Disposition', 'attachment; filename="warmy-1to1-domains-seeds.csv"');
        return res.status(200).send(lines.join('\r\n') + '\r\n');
      }
      const lines = [fmt === 'unique_csv' ? 'seed,seed list,connected domains,from_name' : 'domain,sender,seed list,seed,from_name'];
      targetIds.forEach(lid => {
        const l = listMap.get(lid) || { name: 'List ' + lid, senders: [] };
        const senders = domFilter ? (l.senders || []).filter(s => domFilter.has(s.domain)) : (l.senders || []);
        const seeds = receiversByList[lid] || [];
        if (fmt === 'unique_csv') {
          const domCnt = new Set(senders.map(s => s.domain)).size;
          seeds.forEach(r => lines.push([r.email, l.name, domCnt, r.from_name].map(csvCell).join(',')));
        } else {
          senders.forEach(s => seeds.forEach(r => lines.push([s.domain, s.email, l.name, r.email, r.from_name].map(csvCell).join(','))));
        }
      });
      res.setHeader('Content-Type', 'text/csv; charset=utf-8');
      res.setHeader('Content-Disposition', `attachment; filename="${fmt === 'unique_csv' ? 'warmy-unique-seeds.csv' : 'warmy-seeds-with-domains.csv'}"`);
      return res.status(200).send(lines.join('\r\n') + '\r\n');
    }

    return res.status(404).json({ error: 'Unknown API route: ' + route });
  } catch (err) {
    const msg = err.message || 'Server error';
    const status = /HTTP 40[13]/.test(msg) ? 401 : /No valid|Select at least|not configured/.test(msg) ? 400 : 502;
    return res.status(status).json({ error: msg, logs });
  }
}
