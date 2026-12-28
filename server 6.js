/* Emomty Studios on your own server (Render and so on): serves the site and links the players. No packages needed. */
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto'), zlib = require('zlib');
const PORT = process.env.PORT || 3000, TYPE = { html: 'text/html; charset=utf-8', js: 'text/javascript; charset=utf-8', css: 'text/css; charset=utf-8', json: 'application/json', jpg: 'image/jpeg' };
/* games.pack holds the whole site: an index, then every file (already gzipped, except pictures) */
const PACK = fs.readFileSync(path.join(__dirname, 'games.pack')); if (PACK.toString('latin1', 0, 8) !== 'EMOMTY1\n') throw new Error('games.pack is damaged. Upload it again.');
const hl = PACK.readUInt32BE(8), base = 12 + hl, FILES = new Map(); for (const [p, o, n, z] of JSON.parse(PACK.toString('utf8', 12, base))) { if (base + o + n > PACK.length) throw new Error('games.pack is incomplete. Upload it again.'); const b = PACK.subarray(base + o, base + o + n); FILES.set('/' + p, { b, z, t: TYPE[p.split('.').pop()] || 'application/octet-stream', e: '"' + crypto.createHash('sha1').update(b).digest('hex').slice(0, 16) + '"' }); }
const srv = http.createServer((q, s) => {
  let p; try { p = decodeURIComponent(q.url.split('?')[0]); } catch (e) { s.writeHead(400); return s.end(); }
  if (p === '/healthz') { s.writeHead(200, { 'Content-Type': 'text/plain' }); return s.end('ok'); } if (q.method !== 'GET' && q.method !== 'HEAD') { s.writeHead(405); return s.end(); } if (p.endsWith('/')) p += 'index.html';
  const f = FILES.get(p); if (!f) { s.writeHead(404, { 'Content-Type': 'text/plain' }); return s.end('Not found'); }
  const h = { 'Content-Type': f.t, 'Cache-Control': 'no-cache', ETag: f.e, Vary: 'Accept-Encoding', 'X-Content-Type-Options': 'nosniff' }; if (q.headers['if-none-match'] && q.headers['if-none-match'].includes(f.e)) { s.writeHead(304, h); return s.end(); }
  let b = f.b; if (f.z) { if (/\bgzip\b/.test(q.headers['accept-encoding'] || '')) h['Content-Encoding'] = 'gzip'; else b = zlib.gunzipSync(b); } h['Content-Length'] = b.length; s.writeHead(200, h); s.end(q.method === 'HEAD' ? undefined : b);
});
/* a very small WebSocket relay: whatever arrives for a room goes to everyone else in that room */
const rooms = new Map(), socks = new Set();
const frame = (d, op = 1) => { const n = d.length, h = n < 126 ? Buffer.from([128 | op, n]) : n < 65536 ? Buffer.from([128 | op, 126, n >> 8, n & 255]) : null; return h ? Buffer.concat([h, d]) : null; };
const send = (s, b) => { if (!s.destroyed && s.writableLength < 1 << 20) s.write(b); };
const leave = (s, r) => { const m = rooms.get(r); if (!m) return; m.delete(s); if (!m.size) rooms.delete(r); };
srv.on('upgrade', (q, s) => {
  const k = q.headers['sec-websocket-key']; if (!k || !q.url.startsWith('/emomty')) return s.destroy(); let own = false; try { own = !q.headers.origin || new URL(q.headers.origin).host === q.headers.host; } catch (e) { } if (!own || socks.size >= 2000) return s.destroy();
  s.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + crypto.createHash('sha1').update(k + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64') + '\r\n\r\n');
  s.setNoDelay(true); s.in = new Map(); s.alive = true; socks.add(s); let buf = Buffer.alloc(0);
  const gone = () => { if (!socks.delete(s)) return; for (const [r, id] of s.in) { leave(s, r); const b = frame(Buffer.from(JSON.stringify({ r, f: id, k: 'x' }))); for (const o of rooms.get(r) || []) send(o, b); } s.destroy(); };
  s.on('data', d => { buf = Buffer.concat([buf, d]); for (;;) { if (buf.length < 2) return; const op = buf[0] & 15; let n = buf[1] & 127, i = 2; if (n === 126) { if (buf.length < 4) return; n = buf.readUInt16BE(2); i = 4; } else if (n === 127) return gone(); if (!(buf[1] & 128) || n > 40000) return gone(); if (buf.length < i + 4 + n) return; const m = buf.subarray(i, i + 4), b = Buffer.from(buf.subarray(i + 4, i + 4 + n)); for (let j = 0; j < n; j++) b[j] ^= m[j & 3]; buf = buf.subarray(i + 4 + n); s.alive = true; const now = Date.now(); if (now - (s.t0 || 0) > 1000) { s.t0 = now; s.n = 0; } if (++s.n > 400) return gone();
    if (op === 8) return gone(); if (op === 9) { send(s, frame(b, 10)); continue; } if (op !== 1) continue; let o; try { o = JSON.parse(b.toString()); } catch (e) { continue; } if (!o || typeof o.r !== 'string' || o.r.length > 60 || typeof o.f !== 'string') continue;
    if (o.k === 'x') { s.in.delete(o.r); leave(s, o.r); } else if (!s.in.has(o.r)) { if (s.in.size > 16) continue; s.in.set(o.r, o.f); let m = rooms.get(o.r); if (!m) rooms.set(o.r, m = new Set()); m.add(s); } const out = frame(b); if (out) for (const t of rooms.get(o.r) || []) if (t !== s) send(t, out); } });
  s.on('close', gone); s.on('error', gone); s.on('end', gone);
});
setInterval(() => { for (const s of socks) { if (!s.alive) { s.end(); s.destroy(); continue; } s.alive = false; send(s, frame(Buffer.alloc(0), 9)); } }, 30000);
srv.listen(PORT, () => console.log('Emomty Studios on port ' + PORT));
