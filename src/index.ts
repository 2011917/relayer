import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { promises as fs } from 'node:fs';
import { randomBytes, timingSafeEqual } from 'node:crypto';
import path from 'node:path';
import busboy from 'busboy';
import pg from 'pg';

const PORT = Number(process.env.PORT ?? 8080);
const DATA_DIR = path.resolve(process.env.DATA_DIR ?? 'data');
const FRAMES = path.join(DATA_DIR, 'frames');
const TMP = path.join(DATA_DIR, 'tmp');

const MAX_BYTES = 8 * 1024 * 1024;
const WINDOW_MS = 60_000;
const CODE_RE = /^[a-z]{6}$/;

pg.types.setTypeParser(20, (v) => Number(v));

const connectionString = process.env.DATABASE_URL ?? '';
const pool = new pg.Pool({
  connectionString,
  ssl: /localhost|127\.0\.0\.1/.test(connectionString) ? undefined : { rejectUnauthorized: false },
  max: 5,
});

/* ---------- helpers ---------- */

function keyOk(req: IncomingMessage): boolean {
  const want = process.env.INGEST_KEY ?? '';
  if (!want) return false;
  const raw = req.headers['x-key'];
  const got = Array.isArray(raw) ? raw[0] ?? '' : raw ?? '';
  const a = Buffer.from(got);
  const b = Buffer.from(want);
  return a.length === b.length && timingSafeEqual(a, b);
}

function noContent(res: ServerResponse): void {
  res.writeHead(204);
  res.end();
}

function sendText(res: ServerResponse, status: number, msg: string, extra: Record<string, string> = {}): void {
  const body = Buffer.from(msg);
  res.writeHead(status, {
    'content-type': 'text/plain; charset=utf-8',
    'cache-control': 'no-store',
    'content-length': String(body.length),
    ...extra,
  });
  res.end(body);
}

function sendJson(res: ServerResponse, status: number, value: unknown): void {
  const body = Buffer.from(JSON.stringify(value));
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'cache-control': 'no-store',
    'content-length': String(body.length),
  });
  res.end(body);
}

function methodNotAllowed(res: ServerResponse, allow: string): void {
  sendText(res, 405, 'method not allowed', { allow });
}

/* ---------- ingest ---------- */

async function upsert(code: string, monitor: number, bytes: number, ts: number): Promise<void> {
  try {
    await pool.query(
      `INSERT INTO monitors (code, monitor, first_seen, last_seen, bytes)
       VALUES ($1, $2, $3, $3, $4)
       ON CONFLICT (code, monitor)
       DO UPDATE SET last_seen = EXCLUDED.last_seen, bytes = EXCLUDED.bytes`,
      [code, monitor, ts, bytes],
    );
  } catch (err) {
    console.error('upsert failed', err);
  }
}

async function handleIngest(req: IncomingMessage, res: ServerResponse): Promise<void> {
  const reply = (status: number) => {
    if (res.headersSent) return;
    if (status === 204) noContent(res);
    else sendText(res, status, 'rejected');
  };

  try {
    if (!keyOk(req)) return reply(401);

    const chunks: Buffer[] = [];
    const fields: Record<string, string> = {};
    let size = 0;
    let mime = '';
    let hasFile = false;
    let bad = false;

    const bb = busboy({
      headers: req.headers,
      limits: { fileSize: MAX_BYTES, files: 1, fields: 8, parts: 12 },
    });

    bb.on('field', (name, value) => {
      if (name === 'code' || name === 'monitor') fields[name] = value;
    });

    bb.on('file', (name, stream, info) => {
      if (name !== 'image' || hasFile) {
        stream.resume();
        return;
      }
      hasFile = true;
      mime = info.mimeType ?? '';
      stream.on('data', (chunk: Buffer) => {
        chunks.push(chunk);
        size += chunk.length;
      });
      stream.on('limit', () => {
        bad = true;
      });
    });

    bb.on('error', () => {
      bad = true;
    });

    bb.on('close', () => {
      void (async () => {
        try {
          if (bad || !hasFile || mime !== 'image/jpeg') return reply(400);

          const code = fields.code ?? '';
          const monitor = Number(fields.monitor);
          if (!CODE_RE.test(code)) return reply(400);
          if (!Number.isInteger(monitor) || monitor < 1 || monitor > 16) return reply(400);

          const body = Buffer.concat(chunks);
          if (body.length < 1 || body.length > MAX_BYTES) return reply(400);

          const ts = Date.now();
          const dir = path.join(FRAMES, code);
          const target = path.join(dir, `${monitor}.jpg`);

          try {
            await fs.mkdir(dir, { recursive: true });
            const staged = path.join(TMP, `${randomBytes(8).toString('hex')}.jpg`);
            await fs.writeFile(staged, body);
            await fs.rename(staged, target);
          } catch (err) {
            console.error('disk write failed', err);
          }

          reply(204);
          void upsert(code, monitor, body.length, ts);
        } catch {
          reply(204);
        }
      })();
    });

    req.pipe(bb);
  } catch {
    reply(204);
  }
}

/* ---------- reads ---------- */

async function handleState(res: ServerResponse): Promise<void> {
  try {
    const result = await pool.query(
      `SELECT code, monitor, last_seen, bytes
         FROM monitors
        WHERE last_seen > $1
        ORDER BY last_seen DESC`,
      [Date.now() - WINDOW_MS],
    );
    sendJson(res, 200, result.rows);
  } catch (err) {
    console.error('state failed', err);
    sendJson(res, 200, []);
  }
}

async function handleFrame(req: IncomingMessage, res: ServerResponse, match: RegExpExecArray): Promise<void> {
  const file = path.join(FRAMES, match[1], `${match[2]}.jpg`);
  try {
    const buf = await fs.readFile(file);
    res.writeHead(200, {
      'content-type': 'image/jpeg',
      'cache-control': 'no-store',
      'content-length': String(buf.length),
    });
    res.end(req.method === 'HEAD' ? undefined : buf);
  } catch {
    sendText(res, 404, 'not found');
  }
}

/* ---------- delete ---------- */

async function handleDelete(req: IncomingMessage, res: ServerResponse, code: string, monitor: number): Promise<void> {
  if (!keyOk(req)) return sendText(res, 401, 'unauthorized');

  try {
    await pool.query('DELETE FROM monitors WHERE code = $1 AND monitor = $2', [code, monitor]);
  } catch (err) {
    console.error('delete row failed', err);
    return sendText(res, 500, 'delete failed');
  }

  await fs.rm(path.join(FRAMES, code, `${monitor}.jpg`), { force: true });
  sendJson(res, 200, { deleted: true, code, monitor });
}

/* ---------- page ---------- */

const PAGE = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="color-scheme" content="dark">
<title>frames</title>
<style>
  :root { --bg:#0b0c0e; --tile:#15171b; --line:#262a30; --fg:#e7e9ee; --dim:#8b919c; --warn:#e0a33e; }
  * { box-sizing:border-box; }
  [hidden] { display:none !important; }
  body { margin:0; background:var(--bg); color:var(--fg);
         font:14px/1.4 ui-sans-serif,system-ui,-apple-system,"Segoe UI",Roboto,sans-serif; }
  header { display:flex; align-items:center; gap:14px; padding:14px 18px;
           border-bottom:1px solid var(--line); position:sticky; top:0; background:var(--bg); z-index:5; }
  .brand { font-weight:600; letter-spacing:.08em; text-transform:uppercase; font-size:12px; color:var(--dim); }
  .count { font-size:13px; color:var(--dim); }
  .count b { color:var(--fg); font-variant-numeric:tabular-nums; }
  header .spacer { flex:1; }
  button { font:inherit; font-size:12px; color:var(--fg); background:var(--tile);
           border:1px solid var(--line); border-radius:6px; padding:6px 12px; cursor:pointer; }
  button:hover { background:#1d2026; }
  button:active { transform:translateY(1px); }
  main { display:grid; gap:14px; padding:16px;
         grid-template-columns:repeat(auto-fill,minmax(280px,1fr)); }
  .tile { background:var(--tile); border:1px solid var(--line); border-radius:8px;
          overflow:hidden; transition:opacity .25s, filter .25s; }
  .head { display:flex; align-items:center; gap:10px; padding:8px 10px; border-bottom:1px solid var(--line); }
  .code { font:600 13px/1 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace; letter-spacing:.14em; }
  .mon { margin-left:auto; font:600 11px/1 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;
         color:var(--dim); border:1px solid var(--line); border-radius:4px; padding:3px 6px; }
  .box { background:#000; aspect-ratio:16/10; display:flex; align-items:center; justify-content:center; }
  .box img { width:100%; height:100%; object-fit:contain; display:block; }
  .foot { display:flex; align-items:center; gap:10px; padding:7px 10px; font-size:11px;
          color:var(--dim); font-variant-numeric:tabular-nums; }
  .size { margin-left:auto; font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace; }
  .tile.stale { opacity:.45; filter:grayscale(.85); }
  .tile.stale .age { color:var(--warn); font-weight:600; }
  #empty { display:flex; align-items:center; justify-content:center;
           min-height:60vh; color:var(--dim); letter-spacing:.06em; text-transform:uppercase; font-size:12px; }
</style>
</head>
<body>
<header>
  <span class="brand">frames</span>
  <span class="count"><b id="count">0</b> active</span>
  <span class="spacer"></span>
  <button id="refresh" type="button">refresh</button>
</header>
<main id="grid"></main>
<div id="empty">waiting for streams</div>
<script>
(function () {
  var grid = document.getElementById('grid');
  var empty = document.getElementById('empty');
  var countEl = document.getElementById('count');
  var refresh = document.getElementById('refresh');

  var STALE_MS = 5000;
  var GONE_MS = 60000;

  var tiles = new Map();
  var skew = 0;
  var timer = null;

  function now() { return Date.now() + skew; }

  function fmtAge(ms) {
    var s = Math.max(0, ms) / 1000;
    return s < 10 ? s.toFixed(1) + 's' : Math.round(s) + 's';
  }

  function fmtBytes(n) {
    if (!n) return '0 B';
    if (n < 1024) return n + ' B';
    if (n < 1048576) return (n / 1024).toFixed(1) + ' KB';
    return (n / 1048576).toFixed(2) + ' MB';
  }

  function ensureTile(code, monitor) {
    var id = code + '/' + monitor;
    var tile = tiles.get(id);
    if (tile) return tile;

    var el = document.createElement('article');
    el.className = 'tile';

    var head = document.createElement('div');
    head.className = 'head';
    var codeEl = document.createElement('span');
    codeEl.className = 'code';
    codeEl.textContent = code;
    var monEl = document.createElement('span');
    monEl.className = 'mon';
    monEl.textContent = 'M' + monitor;
    head.appendChild(codeEl);
    head.appendChild(monEl);

    var box = document.createElement('div');
    box.className = 'box';
    var img = document.createElement('img');
    img.alt = code + ' monitor ' + monitor;
    img.decoding = 'async';
    box.appendChild(img);

    var foot = document.createElement('div');
    foot.className = 'foot';
    var ageEl = document.createElement('span');
    ageEl.className = 'age';
    var sizeEl = document.createElement('span');
    sizeEl.className = 'size';
    foot.appendChild(ageEl);
    foot.appendChild(sizeEl);

    el.appendChild(head);
    el.appendChild(box);
    el.appendChild(foot);
    grid.appendChild(el);

    tile = { el: el, img: img, ageEl: ageEl, sizeEl: sizeEl, lastSeen: 0, bytes: 0, url: '', pending: '' };
    tiles.set(id, tile);
    return tile;
  }

  // Keep the old frame on screen until the new one has decoded.
  function setFrame(tile, url) {
    if (tile.url === url || tile.pending === url) return;
    tile.pending = url;
    var probe = new Image();
    probe.onload = function () {
      if (tile.pending !== url) return;
      tile.img.src = url;
      tile.url = url;
      tile.pending = '';
    };
    probe.onerror = function () {
      if (tile.pending === url) tile.pending = '';
    };
    probe.src = url;
  }

  function tick() {
    var t = now();
    var active = 0;

    tiles.forEach(function (tile, id) {
      var age = t - tile.lastSeen;
      if (age > GONE_MS) {
        tile.el.remove();
        tiles.delete(id);
        return;
      }
      active++;
      var stale = age > STALE_MS;
      tile.el.classList.toggle('stale', stale);
      tile.ageEl.textContent = stale ? 'stale · ' + fmtAge(age) : fmtAge(age);
    });

    countEl.textContent = String(active);
    empty.hidden = active > 0;
    grid.hidden = active === 0;
  }

  function render(list) {
    var seen = new Set();

    list.forEach(function (item) {
      var id = item.code + '/' + item.monitor;
      var tile = ensureTile(item.code, item.monitor);
      seen.add(id);
      tile.lastSeen = item.last_seen;
      tile.bytes = item.bytes;
      tile.sizeEl.textContent = fmtBytes(item.bytes);
      setFrame(tile, '/frame/' + item.code + '/' + item.monitor + '.jpg?t=' + item.last_seen);
    });

    tiles.forEach(function (tile, id) {
      if (!seen.has(id)) {
        tile.el.remove();
        tiles.delete(id);
      }
    });

    var ordered = Array.from(tiles.entries()).sort(function (a, b) {
      return b[1].lastSeen - a[1].lastSeen;
    });
    ordered.forEach(function (pair) { grid.appendChild(pair[1].el); });

    tick();
  }

  async function poll() {
    try {
      var res = await fetch('/api/state', { cache: 'no-store' });
      var dateHeader = res.headers.get('date');
      if (dateHeader) {
        var serverNow = Date.parse(dateHeader);
        if (!isNaN(serverNow)) skew = serverNow - Date.now();
      }
      if (res.ok) render(await res.json());
    } catch (err) {
      // network blip: keep the current tiles, the counters keep climbing
    }
    timer = setTimeout(poll, 1000);
  }

  refresh.addEventListener('click', function () {
    clearTimeout(timer);
    poll();
  });

  setInterval(tick, 200);
  tick();
  poll();
})();
</script>
</body>
</html>`;

function handlePage(res: ServerResponse): void {
  const body = Buffer.from(PAGE);
  res.writeHead(200, {
    'content-type': 'text/html; charset=utf-8',
    'cache-control': 'no-store',
    'content-length': String(body.length),
  });
  res.end(body);
}

/* ---------- router ---------- */

async function handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
  const pathname = new URL(req.url ?? '/', 'http://localhost').pathname;
  const method = req.method ?? 'GET';

  if (pathname === '/ingest') {
    if (method === 'POST') return handleIngest(req, res);
    return methodNotAllowed(res, 'POST');
  }

  if (pathname === '/') return noContent(res);
  if (pathname === '/myviewer') return handlePage(res);
  if (pathname === '/api/state') return handleState(res);

  const frameMatch = /^\/frame\/([a-z]{6})\/(\d{1,2})\.jpg$/.exec(pathname);
  if (frameMatch) {
    if (method === 'GET' || method === 'HEAD') return handleFrame(req, res, frameMatch);
    return methodNotAllowed(res, 'GET, HEAD');
  }

  const deleteMatch = /^\/api\/monitor\/([a-z]{6})\/(\d{1,2})$/.exec(pathname);
  if (deleteMatch) {
    if (method === 'DELETE') return handleDelete(req, res, deleteMatch[1], Number(deleteMatch[2]));
    return methodNotAllowed(res, 'DELETE');
  }

  sendText(res, 404, 'not found');
}

/* ---------- boot ---------- */

const server = createServer((req, res) => {
  handle(req, res).catch((err) => {
    console.error('unhandled', err);
    if (!res.headersSent) sendText(res, 500, 'internal error');
    else res.end();
  });
});

async function main(): Promise<void> {
  await fs.mkdir(FRAMES, { recursive: true });
  await fs.mkdir(TMP, { recursive: true });

  server.listen(PORT, '0.0.0.0', () => {
    console.log('listening on ' + PORT);
  });
}

function shutdown(signal: string): void {
  console.log('shutting down: ' + signal);
  server.close(() => {
    void pool.end().finally(() => process.exit(0));
  });
  setTimeout(() => process.exit(0), 8000).unref();
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

void main();