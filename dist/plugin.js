exports.version = 15;  // Rebuilt: master/slave mode, upgrade order, platform-safe sync, version-first skip, strong mirror deletion, debug-gated logs
exports.apiRequired = 14;
exports.description = "Master/slave plugin upgrades: the master broadcasts an upgrade order manually or on a configurable interval; slaves update compatible plugins from the master's plugins folder, exclude storage, skip plugins with the same version or an incompatible platform, and can delete local extras for a strong mirror on matching platforms.";
exports.repo = "hugo529100/hfs-Plugins-sync";
exports.admin_js = 'admin.js';

exports.config = {
  isMaster: {
    type: 'boolean',
    defaultValue: false,
    label: 'Master Mode',
    helperText: 'Off = Slave (default), waits for an upgrade order. On = Master, shows the Broadcast Upgrade Order button. Allow hfs.exe to use UDP 45654 and the HFS HTTP port on the LAN. Platform-specific plugins are skipped on incompatible slaves.'
  },
  autoOrderHours: {
    type: 'number',
    defaultValue: 6,
    min: 0,
    max: 8760,
    label: 'Automatic Order Interval (hours)',
    helperText: 'While in Master Mode, broadcast an upgrade order automatically every N hours (counted from the last manual or automatic order). Set to 0 to disable automatic orders.',
    showIf: config => config.isMaster
  },
  strongMirror: {
    type: 'boolean',
    defaultValue: true,
    label: 'Strong Mirror',
    helperText: 'While this node is a Slave, delete installed plugin folders that do not exist on the master, including their storage. Deletion is skipped when the master and slave use different operating systems or architectures. Disable to keep local extra plugins.',
    showIf: config => !config.isMaster
  },
  debug: {
    type: 'boolean',
    defaultValue: false,
    label: 'Debug logging',
    helperText: 'Write Plugins-sync diagnostics to the HFS plugin output. When off, no Plugins-sync logs are printed.'
  }
};

const UDP_PORT = 45654;
const PROTOCOL = 2;  // v8: platform-safe protocol; older plugins ignore these orders
const MAGIC = 'HFS_PLUGINS_SYNC';
const HEARTBEAT_MS = 15000;
const ORDER_REPEAT_DELAYS = [600, 1500];
const MAX_ORDER_ATTEMPTS = 3;
const MANIFEST_TIMEOUT_MS = 8000;
const FILE_TIMEOUT_MS = 5 * 60 * 1000;
const MAX_URLS = 20;
const MAX_DONE_ORDERS = 200;
const MANIFEST_CACHE_MS = 2000;

exports.init = async api => {
  const fs = require('fs');
  const path = require('path');
  const os = require('os');
  const dgram = require('dgram');
  const crypto = require('crypto');
  const https = require('https');
  const { Readable } = require('stream');
  const { pipeline } = require('stream/promises');
  const platformLib = require('./platform.js');

  const selfId = api.id;
  const localPlatform = process.platform;
  const localArch = process.arch;
  const pluginDir = path.resolve(api.storageDir, '..');  // .../plugins/<id>
  const pluginsRoot = path.dirname(pluginDir);            // .../plugins
  const pubBase = ((api.Const && api.Const.PLUGINS_PUB_URI) || '/~/plugins/') + selfId + '/';
  const manifestPath = pubBase + 'manifest';
  const filePath = pubBase + 'file';
  const masterId = typeof crypto.randomUUID === 'function'
    ? crypto.randomUUID()
    : crypto.randomBytes(16).toString('hex');
  const stagingRoot = path.join(api.storageDir, 'staging');
  const doneOrdersFile = path.join(api.storageDir, 'orders.json');

  let unloading = false;
  let masterToken = null;
  let masterOrder = null;
  let heartbeatTimer = null;
  let autoOrderBase = 0;
  let broadcastGeneration = 0;
  let slaveSocket = null;
  let lastMasterLog = '';
  let manifestCache = null;  // { at, data }
  let worker = null;
  const sockets = new Set();
  const orderStates = new Map();  // orderId -> { status, attempts, order, receivedAt }
  const doneOrders = new Map();   // orderId -> timestamp, persisted so a self-update does not replay an order
  const gaveUpOrders = new Set(); // orders that reached the attempt limit; never retry until a new order arrives
  const hfsServers = new Set();

  // ---------------------------------------------------------------- small helpers

  function isMaster() {
    return Boolean(api.getConfig('isMaster'));
  }

  function debugEnabled() {
    const value = api.getConfig('debug');
    return value === true || value === 'true' || value === 1 || value === '1';
  }

  function strongMirrorEnabled() {
    const value = api.getConfig('strongMirror');
    return !(value === false || value === 'false' || value === 0 || value === '0');
  }

  const logDebug = (...args) => {
    if (debugEnabled()) api.log(...args);
  };

  function stopped() {
    return unloading || isMaster();
  }

  function isStorageName(name) {
    return String(name).toLowerCase() === 'storage';
  }

  function normalizeVersion(v) {
    if (typeof v === 'number' && Number.isFinite(v)) v = String(v);
    if (typeof v !== 'string') return null;
    const m = /^(\d+(?:\.\d+)*)/.exec(v.trim());
    if (!m) return null;
    const s = m[1].replace(/(?:\.0+)+$/, '');
    return s || '0';
  }

  function readVersionFromSource(source) {
    const m = /exports\.version\s*=\s*['"]?(\d+(?:\.\d+)*)/.exec(source);
    return m ? normalizeVersion(m[1]) : null;
  }

  function readPluginVersion(pluginJs) {
    try {
      return readVersionFromSource(fs.readFileSync(pluginJs, 'utf8'));
    } catch {
      return null;
    }
  }

  function canonicalPluginName(name) {
    const value = String(name);
    return (localPlatform === 'win32' || localPlatform === 'darwin') ? value.toLowerCase() : value;
  }

  function safePluginName(name) {
    if (typeof name !== 'string' || !name || name === '.' || name === '..') return null;
    if (/[\\/]/.test(name) || isStorageName(name)) return null;
    return name;
  }

  function safeRelPath(p) {
    if (typeof p !== 'string' || !p || path.isAbsolute(p)) return null;
    const parts = p.replace(/\\/g, '/').split('/');
    if (parts.some(part => !part || part === '.' || part === '..' || isStorageName(part))) return null;
    return parts.join('/');
  }

  function isInside(parent, child) {
    const rel = path.relative(parent, child);
    return Boolean(rel) && !rel.startsWith('..') && !path.isAbsolute(rel);
  }

  function ipToInt(ip) {
    return ip.split('.').reduce((acc, part) => ((acc << 8) + (Number(part) & 255)) >>> 0, 0);
  }

  function intToIp(n) {
    return [n >>> 24, (n >>> 16) & 255, (n >>> 8) & 255, n & 255].join('.');
  }

  function getLanIps() {
    const result = new Set();
    try {
      for (const list of Object.values(os.networkInterfaces())) {
        for (const a of list || []) {
          if (!a || a.internal) continue;
          if (a.family !== 'IPv4' && a.family !== 4) continue;
          result.add(a.address);
        }
      }
    } catch { /* ignore */ }
    return [...result];
  }

  function getBroadcastTargets() {
    const targets = new Set(['255.255.255.255']);
    try {
      for (const list of Object.values(os.networkInterfaces())) {
        for (const a of list || []) {
          if (!a || a.internal || !a.netmask) continue;
          if (a.family !== 'IPv4' && a.family !== 4) continue;
          const mask = ipToInt(a.netmask);
          if (mask === 0xFFFFFFFF) continue;
          targets.add(intToIp((ipToInt(a.address) | (~mask >>> 0)) >>> 0));
        }
      }
    } catch { /* ignore */ }
    return [...targets];
  }

  // ---------------------------------------------------------------- file scanning

  function scanFiles(dir) {
    const files = [];
    const walk = (current, rel) => {
      let entries;
      try {
        entries = fs.readdirSync(current, { withFileTypes: true });
      } catch {
        return;
      }
      for (const entry of entries) {
        if (isStorageName(entry.name) || entry.isSymbolicLink()) continue;
        const abs = path.join(current, entry.name);
        const relPath = rel ? rel + '/' + entry.name : entry.name;
        let st;
        try {
          st = fs.statSync(abs);
        } catch {
          continue;
        }
        if (st.isDirectory()) {
          walk(abs, relPath);
        } else if (st.isFile()) {
          files.push({ path: relPath, size: st.size, mode: st.mode & 0o777 });
        }
      }
    };
    walk(dir, '');
    files.sort((a, b) => a.path < b.path ? -1 : a.path > b.path ? 1 : 0);
    return files;
  }

  function scanPlugins() {
    let entries;
    try {
      entries = fs.readdirSync(pluginsRoot, { withFileTypes: true });
    } catch {
      return [];
    }
    const plugins = [];
    for (const entry of entries) {
      if (isStorageName(entry.name)) continue;
      const dir = path.join(pluginsRoot, entry.name);
      let st;
      try {
        st = fs.statSync(dir);
      } catch {
        continue;
      }
      if (!st.isDirectory()) continue;
      const pluginJs = path.join(dir, 'plugin.js');
      let fileStat;
      try {
        fileStat = fs.statSync(pluginJs);
      } catch {
        continue;  // not a plugin folder
      }
      if (!fileStat.isFile()) continue;
      let source;
      try {
        source = fs.readFileSync(pluginJs, 'utf8');
      } catch {
        continue;
      }
      const files = scanFiles(dir);
      if (!files.length) continue;
      plugins.push({
        name: entry.name,
        version: readVersionFromSource(source),
        files: platformLib.annotateFiles(dir, files),
        ...platformLib.analyzeSource(source)
      });
    }
    plugins.sort((a, b) => a.name < b.name ? -1 : a.name > b.name ? 1 : 0);
    return plugins;
  }

  function localMatchesRemote(localDir, remoteFiles) {
    if (!Array.isArray(remoteFiles) || !remoteFiles.length) return false;
    for (const file of remoteFiles) {
      const rel = safeRelPath(file.path);
      if (!rel) return false;
      const target = path.join(localDir, ...rel.split('/'));
      if (!isInside(localDir, target)) return false;
      let st;
      try {
        st = fs.statSync(target);
      } catch {
        return false;
      }
      if (!st.isFile() || st.size !== file.size) return false;
    }
    return true;
  }

  function listLocalPluginNames() {
    let entries;
    try {
      entries = fs.readdirSync(pluginsRoot, { withFileTypes: true });
    } catch {
      return [];
    }
    const names = [];
    for (const entry of entries) {
      if (!entry.isDirectory() || entry.isSymbolicLink() || isStorageName(entry.name)) continue;
      const name = safePluginName(entry.name);
      if (!name) continue;
      try {
        if (fs.statSync(path.join(pluginsRoot, name, 'plugin.js')).isFile()) names.push(name);
      } catch { /* not a plugin folder */ }
    }
    names.sort();
    return names;
  }

  function getManifest() {
    const now = Date.now();
    if (!manifestCache || now - manifestCache.at > MANIFEST_CACHE_MS) {
      manifestCache = {
        at: now,
        data: {
          m: MAGIC,
          v: PROTOCOL,
          masterId,
          hostname: os.hostname(),
          platform: localPlatform,
          arch: localArch,
          generatedAt: now,
          plugins: scanPlugins()
        }
      };
    }
    return manifestCache.data;
  }

  function resolvePluginFile(pluginName, relPath) {
    const name = safePluginName(pluginName);
    const rel = safeRelPath(relPath);
    if (!name || !rel) return null;
    const dir = path.join(pluginsRoot, name);
    if (!isInside(pluginsRoot, dir)) return null;
    let realDir;
    try {
      if (!fs.statSync(dir).isDirectory()) return null;
      realDir = fs.realpathSync(dir);
    } catch {
      return null;
    }
    const target = path.join(dir, ...rel.split('/'));
    if (!isInside(dir, target)) return null;
    let realTarget;
    try {
      realTarget = fs.realpathSync(target);
      if (!fs.statSync(realTarget).isFile()) return null;
    } catch {
      return null;
    }
    if (!isInside(realDir, realTarget)) return null;
    if (isStorageName(path.basename(realDir))) return null;
    // Resolve aliases (e.g. Windows 8.3 names) before checking for a storage component.
    if (path.relative(realDir, realTarget).replace(/\\/g, '/').split('/').some(isStorageName)) return null;
    return realTarget;
  }

  // ---------------------------------------------------------------- persisted completed orders

  function loadDoneOrders() {
    try {
      const data = JSON.parse(fs.readFileSync(doneOrdersFile, 'utf8'));
      const source = data && data.done && typeof data.done === 'object' ? data.done : data;
      if (source && typeof source === 'object') {
        for (const [id, ts] of Object.entries(source)) {
          if (typeof id === 'string' && id && typeof ts === 'number') doneOrders.set(id, ts);
        }
      }
      pruneDoneOrders();
    } catch { /* first run */ }
  }

  function pruneDoneOrders() {
    while (doneOrders.size > MAX_DONE_ORDERS) {
      let oldestId = null;
      let oldestTs = Infinity;
      for (const [id, ts] of doneOrders) {
        if (ts < oldestTs) {
          oldestTs = ts;
          oldestId = id;
        }
      }
      if (!oldestId) break;
      doneOrders.delete(oldestId);
    }
  }

  function rememberDone(id) {
    doneOrders.set(id, Date.now());
    pruneDoneOrders();
    try {
      fs.mkdirSync(api.storageDir, { recursive: true });
      const temp = doneOrdersFile + '.tmp';
      fs.writeFileSync(temp, JSON.stringify({ done: Object.fromEntries(doneOrders) }));
      fs.renameSync(temp, doneOrdersFile);
    } catch (e) {
      logDebug(`[slave] cannot persist order state: ${e.message || e}`);
    }
  }

  // ---------------------------------------------------------------- HTTP routes (used by the master)

  function tokenOk(token) {
    if (typeof token !== 'string' || !masterToken) return false;
    const a = Buffer.from(token);
    const b = Buffer.from(masterToken);
    return a.length === b.length && crypto.timingSafeEqual(a, b);
  }

  function requestToken(ctx) {
    try {
      const header = typeof ctx.get === 'function' ? ctx.get('x-plugins-sync-token') : undefined;
      return header || ctx.query?.token;
    } catch {
      return ctx.query?.token;
    }
  }

  function authorize(ctx) {
    if (!isMaster() || !tokenOk(requestToken(ctx))) {
      ctx.status = 404;
      return false;
    }
    let protocol = 0;
    try {
      protocol = Number(ctx.get('x-plugins-sync-protocol')) || 0;
    } catch { /* ignore */ }
    if (protocol < PROTOCOL) {
      ctx.status = 426;
      ctx.body = 'Plugins-sync client is too old; update the plugin to version 8 or newer';
      return false;
    }
    return true;
  }

  if (typeof api.registerPublicRoute === 'function') {
    try {
      api.registerPublicRoute('manifest', ctx => {
        if (!authorize(ctx)) return;
        ctx.set('Cache-Control', 'no-store');
        ctx.type = 'application/json; charset=utf-8';
        ctx.body = JSON.stringify(getManifest());
      });
      api.registerPublicRoute('file', ctx => {
        if (!authorize(ctx)) return;
        const file = resolvePluginFile(ctx.query?.plugin, ctx.query?.path);
        if (!file) {
          ctx.status = 404;
          return;
        }
        let st;
        try {
          st = fs.statSync(file);
        } catch {
          ctx.status = 404;
          return;
        }
        ctx.set('Cache-Control', 'no-store');
        ctx.set('X-Content-Type-Options', 'nosniff');
        ctx.type = 'application/octet-stream';
        ctx.length = st.size;
        ctx.body = fs.createReadStream(file);
      });
    } catch (e) {
      logDebug(`[master] cannot register public routes: ${e.message || e}`);
      api.setError?.('Plugins-sync: cannot register public routes');
    }
  } else {
    logDebug('[master] HFS API does not support registerPublicRoute; slaves cannot download plugins');
  }

  // ---------------------------------------------------------------- master mode

  function getHfsPorts() {
    const seen = new Set();
    const ports = [];
    for (const server of hfsServers) {
      try {
        if (!server.listening) continue;
        const address = server.address();
        if (!address || typeof address === 'string') continue;
        const protocol = server.name === 'https' || server instanceof https.Server ? 'https' : 'http';
        const key = protocol + ':' + address.port;
        if (seen.has(key)) continue;
        seen.add(key);
        ports.push({ protocol, port: address.port });
      } catch { /* ignore */ }
    }
    if (!ports.length) {
      const port = Number(api.getHfsConfig('port')) || 80;
      ports.push({ protocol: 'http', port });
    }
    ports.sort((a, b) =>
      (a.protocol === 'http' ? 0 : 1) - (b.protocol === 'http' ? 0 : 1) || a.port - b.port);
    return ports;
  }

  function formatBase(protocol, host, port) {
    const defaultPort = protocol === 'https' ? 443 : 80;
    return `${protocol}://${host}${port === defaultPort ? '' : ':' + port}`;
  }

  function getBaseUrls(ctx) {
    const urls = [];
    const seen = new Set();
    const add = value => {
      if (typeof value !== 'string') return;
      let parsed;
      try {
        parsed = new URL(value.trim());
      } catch {
        return;
      }
      if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') return;
      // Never broadcast credentials, query strings, or hashes that may be present in base_url.
      parsed.username = '';
      parsed.password = '';
      parsed.search = '';
      parsed.hash = '';
      const url = parsed.href.replace(/\/+$/, '');
      if (seen.has(url) || urls.length >= MAX_URLS) return;
      seen.add(url);
      urls.push(url);
    };

    add(api.getHfsConfig('base_url'));
    const ips = getLanIps();
    for (const { protocol, port } of getHfsPorts()) {
      for (const ip of ips) add(formatBase(protocol, ip, port));
    }
    if (ctx) {
      try {
        const prefix = (ctx.state && ctx.state.revProxyPath) || '';
        add(ctx.origin + prefix);
      } catch { /* ignore */ }
    }
    return urls;
  }

  function sendUdp(payload, target) {
    return new Promise(resolve => {
      let socket;
      try {
        socket = dgram.createSocket('udp4');
      } catch {
        resolve();
        return;
      }
      sockets.add(socket);
      let finished = false;
      const finish = () => {
        if (finished) return;
        finished = true;
        sockets.delete(socket);
        try { socket.close(); } catch { /* ignore */ }
        resolve();
      };
      socket.on('error', finish);
      try {
        socket.bind(0, () => {
          try { socket.setBroadcast(true); } catch { /* ignore */ }
          try {
            socket.send(payload, UDP_PORT, target, finish);
          } catch {
            finish();
          }
        });
      } catch {
        finish();
      }
    });
  }

  async function broadcastState(ctx) {
    if (!isMaster() || !masterToken) return 0;
    // The last order stays active until a newer order is issued, or this node stops being master.
    // This lets slaves that were offline when the button was pressed catch up when they return.
    const order = masterOrder ? { id: masterOrder.id, ts: masterOrder.ts } : null;
    const urls = getBaseUrls(ctx);
    if (masterOrder) {
      for (const url of masterOrder.urls) {
        if (urls.length >= MAX_URLS) break;
        if (!urls.includes(url)) urls.push(url);
      }
    }
    const payload = Buffer.from(JSON.stringify({
      m: MAGIC,
      v: PROTOCOL,
      kind: 'state',
      masterId,
      hostname: os.hostname(),
      token: masterToken,
      urls,
      manifestPath,
      filePath,
      order
    }));
    const targets = getBroadcastTargets();
    await Promise.all(targets.map(target => sendUdp(payload, target)));
    return targets.length;
  }

  function autoOrderIntervalMs() {
    const hours = Number(api.getConfig('autoOrderHours'));
    if (!Number.isFinite(hours) || hours <= 0) return 0;
    const ms = hours * 60 * 60 * 1000;
    return Number.isFinite(ms) && ms > 0 ? ms : 0;
  }

  async function maybeAutoOrder() {
    if (!isMaster() || !masterToken || !autoOrderBase) return false;
    const interval = autoOrderIntervalMs();
    if (!interval) return false;
    if (Date.now() - autoOrderBase < interval) return false;
    await issueUpgrade(undefined, 'auto');
    return true;
  }

  async function heartbeatTick() {
    if (await maybeAutoOrder()) return; // issueUpgrade already broadcast the new order
    await broadcastState();
  }

  async function issueUpgrade(ctx, source = 'manual') {
    if (!isMaster()) throw new Error('This node is not in Master mode');
    if (!masterToken) startMaster();
    manifestCache = null;
    const urls = getBaseUrls(ctx);
    if (!ctx && masterOrder) {
      // Scheduled orders keep URLs captured from the last manual request (e.g. a reverse-proxy prefix).
      for (const url of masterOrder.urls) {
        if (urls.length >= MAX_URLS) break;
        if (!urls.includes(url)) urls.push(url);
      }
    }
    masterOrder = {
      id: crypto.randomBytes(12).toString('hex'),
      ts: Date.now(),
      urls
    };
    autoOrderBase = Date.now();
    const generation = ++broadcastGeneration;
    const sent = await broadcastState(ctx);
    logDebug(`[master] ${source === 'auto' ? 'automatic ' : ''}upgrade order ${masterOrder.id} broadcast to ${sent} broadcast address(es)`);
    for (const delay of ORDER_REPEAT_DELAYS) {
      api.setTimeout(() => {
        if (generation !== broadcastGeneration || !isMaster()) return;
        broadcastState().catch(e => logDebug(`[master] broadcast failed: ${e.message || e}`));
      }, delay);
    }
    return { id: masterOrder.id, targets: sent };
  }

  function startMaster() {
    stopSlave();
    if (masterToken) return;
    masterToken = crypto.randomBytes(24).toString('hex');
    masterOrder = null;
    autoOrderBase = Date.now();
    manifestCache = null;
    if (heartbeatTimer) clearInterval(heartbeatTimer);
    heartbeatTimer = api.setInterval(() => {
      heartbeatTick().catch(e => logDebug(`[master] heartbeat failed: ${e.message || e}`));
    }, HEARTBEAT_MS);
    broadcastState().catch(e => logDebug(`[master] initial broadcast failed: ${e.message || e}`));
  }

  function stopMaster() {
    if (heartbeatTimer) {
      clearInterval(heartbeatTimer);
      heartbeatTimer = null;
    }
    masterToken = null;
    masterOrder = null;
    autoOrderBase = 0;
    manifestCache = null;
    broadcastGeneration++;
  }

  // ---------------------------------------------------------------- slave mode

  function startSlave() {
    stopMaster();
    if (slaveSocket) return;
    const socket = dgram.createSocket({ type: 'udp4', reuseAddr: true });
    slaveSocket = socket;
    socket.on('error', err => {
      logDebug(`[slave] UDP listener error: ${err.message || err}`);
      if (slaveSocket === socket) slaveSocket = null;
      try { socket.close(); } catch { /* ignore */ }
    });
    socket.on('message', (msg, rinfo) => {
      try {
        onMessage(msg, rinfo);
      } catch (e) {
        logDebug(`[slave] bad UDP message: ${e.message || e}`);
      }
    });
    socket.bind(UDP_PORT, () => {
      logDebug(`[slave] waiting for master upgrade order on UDP ${UDP_PORT}`);
    });
  }

  function stopSlave() {
    const socket = slaveSocket;
    slaveSocket = null;
    if (socket) {
      try { socket.close(); } catch { /* ignore */ }
    }
  }

  function onMessage(msg, rinfo) {
    if (!msg || msg.length > 65500 || stopped()) return;
    let data;
    try {
      data = JSON.parse(msg.toString('utf8'));
    } catch {
      return;
    }
    if (!data || data.m !== MAGIC || data.v !== PROTOCOL || data.kind !== 'state') return;
    if (typeof data.token !== 'string' || !data.token || data.token.length > 256) return;
    if (typeof data.masterId !== 'string' || !data.masterId) return;
    if (typeof data.manifestPath !== 'string' || !data.manifestPath.startsWith('/')) return;
    if (typeof data.filePath !== 'string' || !data.filePath.startsWith('/')) return;
    const urls = Array.isArray(data.urls)
      ? data.urls.filter(u => typeof u === 'string' && /^https?:\/\//i.test(u)).slice(0, MAX_URLS)
      : [];
    if (!urls.length) return;

    const masterName = typeof data.hostname === 'string' ? data.hostname.slice(0, 80) : '';
    const masterKey = data.masterId + '|' + masterName;
    if (masterKey !== lastMasterLog) {
      lastMasterLog = masterKey;
      logDebug(`[slave] master detected: ${masterName || 'unknown'}${rinfo && rinfo.address ? ' (' + rinfo.address + ')' : ''}, waiting for order`);
    }

    const order = data.order;
    if (!order || typeof order.id !== 'string' || !order.id || order.id.length > 128) return;
    receiveOrder({
      id: order.id,
      ts: typeof order.ts === 'number' ? order.ts : Date.now(),
      masterId: data.masterId,
      token: data.token,
      urls,
      manifestPath: data.manifestPath,
      filePath: data.filePath
    });
  }

  function receiveOrder(order) {
    if (stopped() || doneOrders.has(order.id) || gaveUpOrders.has(order.id)) return;
    let record = orderStates.get(order.id);
    if (record) {
      if (record.status === 'pending' || record.status === 'running') return;
      if (record.status === 'failed') {
        if (record.attempts >= MAX_ORDER_ATTEMPTS) return;
        record.status = 'pending';
        record.order = order;
      }
    } else {
      record = { status: 'pending', attempts: 0, order, receivedAt: Date.now() };
      orderStates.set(order.id, record);
    }
    runWorker();
  }

  function pruneOrderStates() {
    const cutoff = Date.now() - 60 * 60 * 1000;
    for (const [id, record] of orderStates) {
      if (record.status === 'failed' && record.receivedAt < cutoff) orderStates.delete(id);
    }
    while (orderStates.size > 50) {
      const first = orderStates.keys().next().value;
      if (first === undefined) break;
      orderStates.delete(first);
    }
  }

  function runWorker() {
    if (worker) return;
    worker = (async () => {
      try {
        while (!stopped()) {
          let next = null;
          for (const [id, record] of orderStates) {
            if (record.status === 'pending') {
              next = [id, record];
              break;
            }
          }
          if (!next) break;
          const [id, record] = next;
          record.status = 'running';
          record.attempts++;
          logDebug(`[slave] syncing for order ${id} (attempt ${record.attempts}/${MAX_ORDER_ATTEMPTS})`);
          try {
            await runSync(record.order);
            rememberDone(id);
            orderStates.delete(id);
            logDebug(`[slave] upgrade order ${id} done`);
          } catch (e) {
            if (stopped()) {
              record.status = 'failed';
              break;
            }
            record.status = 'failed';
            logDebug(`[slave] upgrade order ${id} failed: ${e.message || e}`);
            if (record.attempts >= MAX_ORDER_ATTEMPTS) {
              gaveUpOrders.add(id);
              logDebug(`[slave] giving up order ${id} after ${record.attempts} attempts`);
            }
          }
          pruneOrderStates();
        }
      } finally {
        worker = null;
      }
    })();
    worker.catch(e => {
      logDebug(`[slave] sync worker error: ${e.message || e}`);
      worker = null;
    });
  }

  // ---------------------------------------------------------------- download + apply

  function joinUrl(base, pathname) {
    const b = String(base).replace(/\/+$/, '');
    let p = String(pathname);
    if (!p.startsWith('/')) p = '/' + p;
    return b + p;
  }

  async function fetchManifest(order) {
    let lastError = null;
    for (const base of order.urls) {
      try {
        const url = joinUrl(base, order.manifestPath);
        const res = await fetch(url, {
          signal: AbortSignal.timeout(MANIFEST_TIMEOUT_MS),
          headers: {
            'cache-control': 'no-store',
            'x-plugins-sync-token': order.token,
            'x-plugins-sync-protocol': String(PROTOCOL)
          }
        });
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        const text = await res.text();
        if (text.length > 20_000_000) throw new Error('manifest too large');
        const manifest = JSON.parse(text);
        if (!manifest || manifest.m !== MAGIC || !Array.isArray(manifest.plugins)) {
          throw new Error('unexpected manifest');
        }
        if (manifest.v !== PROTOCOL) {
          throw new Error('unsupported manifest protocol; update the master to v8 or newer');
        }
        if (manifest.masterId !== order.masterId) throw new Error('master identity mismatch');
        return { manifest, base };
      } catch (e) {
        lastError = e;
      }
    }
    throw new Error(`cannot reach master${lastError ? ': ' + (lastError.message || lastError) : ''}`);
  }

  async function downloadFile(url, dest, expectedSize, token) {
    let res;
    try {
      res = await fetch(url, {
        signal: AbortSignal.timeout(FILE_TIMEOUT_MS),
        headers: {
          'cache-control': 'no-store',
          'x-plugins-sync-token': token,
          'x-plugins-sync-protocol': String(PROTOCOL)
        }
      });
    } catch (e) {
      throw new Error(`download failed: ${e.message || e}`);
    }
    if (!res.ok) throw new Error(`download HTTP ${res.status}`);
    const part = dest + '.part';
    fs.mkdirSync(path.dirname(dest), { recursive: true });
    try {
      if (res.body && typeof Readable.fromWeb === 'function') {
        await pipeline(Readable.fromWeb(res.body), fs.createWriteStream(part));
      } else {
        const buffer = Buffer.from(await res.arrayBuffer());
        fs.writeFileSync(part, buffer);
      }
      const size = fs.statSync(part).size;
      if (typeof expectedSize === 'number' && size !== expectedSize) {
        throw new Error(`size mismatch (${size} != ${expectedSize})`);
      }
      try { fs.rmSync(dest, { force: true }); } catch { /* ignore */ }
      fs.renameSync(part, dest);
    } catch (e) {
      try { fs.rmSync(part, { force: true }); } catch { /* ignore */ }
      throw e;
    }
  }

  async function syncPlugin(remote, base, order) {
    const name = safePluginName(remote.name);
    if (!name) throw new Error('invalid plugin name');
    const dir = path.join(pluginsRoot, name);
    if (!isInside(pluginsRoot, dir)) throw new Error('plugin path escapes plugins folder');
    if (!Array.isArray(remote.files) || !remote.files.length) throw new Error('empty file list');
    for (const file of remote.files) {
      if (!file || !safeRelPath(file.path)) throw new Error(`invalid file path: ${file && file.path}`);
    }

    const stageDir = path.join(stagingRoot, name);
    fs.rmSync(stageDir, { recursive: true, force: true });
    fs.mkdirSync(stageDir, { recursive: true });
    try {
      for (const file of remote.files) {
        if (stopped()) throw new Error('mode changed; sync aborted');
        const rel = safeRelPath(file.path);
        const dest = path.join(stageDir, ...rel.split('/'));
        if (!isInside(stageDir, dest)) throw new Error(`invalid file path: ${file.path}`);
        const query = new URLSearchParams({ plugin: name, path: rel });
        const url = joinUrl(base, order.filePath) + '?' + query.toString();
        await downloadFile(url, dest, typeof file.size === 'number' ? file.size : undefined, order.token);
      }

      // Move plugin.js last, so HFS reloads the plugin only after the rest of its files are in place.
      const files = remote.files.slice().sort((a, b) =>
        Number(a.path === 'plugin.js') - Number(b.path === 'plugin.js'));
      for (const file of files) {
        if (stopped()) throw new Error('mode changed; sync aborted');
        const rel = safeRelPath(file.path);
        const src = path.join(stageDir, ...rel.split('/'));
        const dest = path.join(dir, ...rel.split('/'));
        if (!isInside(dir, dest)) throw new Error(`invalid destination: ${file.path}`);
        fs.mkdirSync(path.dirname(dest), { recursive: true });
        try {
          fs.renameSync(src, dest);
        } catch {
          fs.copyFileSync(src, dest);
          try { fs.rmSync(src, { force: true }); } catch { /* ignore */ }
        }
        if (typeof file.mode === 'number' && process.platform !== 'win32') {
          try { fs.chmodSync(dest, file.mode | 0o200); } catch { /* not supported on this platform */ }
        }
      }
    } finally {
      fs.rmSync(stageDir, { recursive: true, force: true });
    }
  }

  async function runSync(order) {
    if (stopped()) throw new Error('mode changed; sync aborted');
    const { manifest, base } = await fetchManifest(order);

    if (typeof manifest.platform !== 'string' || typeof manifest.arch !== 'string') {
      throw new Error('master is too old (platform information missing); update the master to v8 or newer');
    }
    const remotePlatform = manifest.platform;
    const remoteArch = manifest.arch;
    const platformDiffers = remotePlatform !== localPlatform || remoteArch !== localArch;
    if (platformDiffers) {
      logDebug(`[slave] master platform ${remotePlatform}/${remoteArch}, local ${localPlatform}/${localArch}; applying platform filters`);
    }

    const updates = [];
    const skipped = [];
    const platformSkipped = [];
    for (const remote of manifest.plugins) {
      if (!remote || typeof remote.name !== 'string' || !Array.isArray(remote.files)) continue;
      const name = safePluginName(remote.name);
      if (!name) continue;
      const localDir = path.join(pluginsRoot, name);
      const localVersion = readPluginVersion(path.join(localDir, 'plugin.js'));
      const remoteVersion = normalizeVersion(remote.version);

      if (localVersion != null && remoteVersion != null && localVersion === remoteVersion) {
        // Check the version first: never download or overwrite a same-version plugin.
        skipped.push(name);
        continue;
      }

      let files = remote.files;
      if (platformDiffers) {
        const check = platformLib.pluginCompatibility(remote, remotePlatform, remoteArch, localPlatform, localArch);
        if (!check.compatible) {
          platformSkipped.push(name);
          logDebug(`[slave] skipping platform-specific plugin ${name}: ${check.reason}`);
          continue;
        }
        files = platformLib.filterFiles(files, remotePlatform, remoteArch, localPlatform, localArch);
        if (!files.length) {
          platformSkipped.push(name);
          logDebug(`[slave] skipping plugin ${name}: no files for ${localPlatform}/${localArch}`);
          continue;
        }
      }

      if (localVersion == null || remoteVersion == null) {
        // No comparable version: avoid overwriting when the file list and sizes already match.
        if (localMatchesRemote(localDir, files)) {
          skipped.push(name);
          continue;
        }
      }

      updates.push({ ...remote, files });
    }

    // Strong mirror: delete installed plugin folders that the master no longer has.
    // Do not delete on a different platform/architecture: local extras may be
    // platform-specific variants (e.g. Windows master with Linux/Android slaves).
    // A manifest that does not even list Plugins-sync is treated as incomplete and
    // never triggers deletion, to avoid wiping everything after a scan failure.
    const remoteNames = new Set();
    for (const remote of manifest.plugins) {
      if (!remote || typeof remote.name !== 'string') continue;
      const name = safePluginName(remote.name);
      if (name) remoteNames.add(canonicalPluginName(name));
    }
    let deleted = 0;
    let deleteFailed = 0;
    if (strongMirrorEnabled()) {
      if (platformDiffers) {
        logDebug('[slave] skipping strong-mirror deletion: master and slave platforms differ');
      } else if (remoteNames.has(canonicalPluginName(selfId))) {
        for (const name of listLocalPluginNames()) {
          const canonical = canonicalPluginName(name);
          if (canonical === canonicalPluginName(selfId) || remoteNames.has(canonical)) continue;
          if (stopped()) throw new Error('mode changed; sync aborted');
          const dir = path.join(pluginsRoot, name);
          if (!isInside(pluginsRoot, dir)) continue;
          try {
            fs.rmSync(dir, { recursive: true, force: true });
            deleted++;
            logDebug(`[slave] deleted extra plugin: ${name}`);
          } catch (e) {
            deleteFailed++;
            logDebug(`[slave] failed to delete extra plugin ${name}: ${e.message || e}`);
          }
        }
      } else {
        logDebug('[slave] skipping strong-mirror deletion: master manifest does not include Plugins-sync');
      }
    }

    // Update every other plugin first and this plugin last (it may make HFS reload us).
    updates.sort((a, b) => Number(a.name === selfId) - Number(b.name === selfId));
    logDebug(`[slave] ${manifest.hostname || 'master'}: ${updates.length} plugin(s) to update, ${skipped.length} already up to date, ${platformSkipped.length} skipped for platform, ${deleted} extra plugin(s) deleted${deleteFailed ? `, ${deleteFailed} delete failure(s)` : ''}`);
    if (!updates.length) return;

    fs.rmSync(stagingRoot, { recursive: true, force: true });
    fs.mkdirSync(stagingRoot, { recursive: true });
    const failed = [];
    for (const remote of updates) {
      if (stopped()) throw new Error('mode changed; sync aborted');
      try {
        await syncPlugin(remote, base, order);
        logDebug(`[slave] updated plugin: ${remote.name} (version ${normalizeVersion(remote.version) ?? 'unknown'})`);
      } catch (e) {
        if (stopped()) throw e;
        failed.push(remote.name);
        logDebug(`[slave] failed to update plugin ${remote.name}: ${e.message || e}`);
      }
    }
    fs.rmSync(stagingRoot, { recursive: true, force: true });
    if (failed.length) throw new Error(`failed plugins: ${failed.join(', ')}`);
  }

  // ---------------------------------------------------------------- mode switching + lifecycle

  function applyMode() {
    if (isMaster()) startMaster();
    else startSlave();
  }

  try {
    await api.onServer(server => {
      hfsServers.add(server);
      return () => hfsServers.delete(server);
    });
  } catch (e) {
    logDebug(`[master] cannot inspect HFS servers: ${e.message || e}`);
  }

  loadDoneOrders();
  api.subscribeConfig('isMaster', applyMode);
  api.subscribeConfig('autoOrderHours', () => {
    if (isMaster()) autoOrderBase = Date.now();
  });

  return {
    customRest: {
      triggerUpgrade(_params, ctx) {
        if (!api.ctxAdminAccess(ctx)) throw 403;
        if (!isMaster()) throw new Error('Enable Master Mode and save the settings first');
        if (!masterToken) startMaster();
        return issueUpgrade(ctx);
      }
    },
    unload() {
      unloading = true;
      try { stopSlave(); } catch { /* ignore */ }
      try { stopMaster(); } catch { /* ignore */ }
      for (const socket of [...sockets]) {
        try { socket.close(); } catch { /* ignore */ }
      }
      sockets.clear();
    }
  };
};
