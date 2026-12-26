// The private trial: the player, the whole queue, and a copy of the queue's data, behind Cloudflare Access.
// Every request is refused unless Access signed the visitor in (ctx.access), so nothing shows before sign-in is on.
import PLAYER from '../index.html';
import MANIFEST from '../manifest.json';
import ICON192 from '../icon-192.png';
import ICON512 from '../icon-512.png';
import SHELL from './shell.html';
import SHIM from './shim.txt';
import GLUE from './glue.txt';
import PLAY from './play.txt';
import SW from './sw.txt';
import SETUP from './setup.html';

const H = (type, extra) => ({ 'Content-Type': type, 'Cache-Control': 'private, no-cache', 'X-Content-Type-Options': 'nosniff', 'Referrer-Policy': 'same-origin', 'X-Frame-Options': 'SAMEORIGIN', ...extra });
const html = (s, status = 200) => new Response(s, { status, headers: H('text/html; charset=utf-8') });
const js = s => new Response(s, { headers: H('text/javascript; charset=utf-8') });
const json = (s, status = 200) => new Response(typeof s === 'string' ? s : JSON.stringify(s), { status, headers: H('application/json') });
const PAGE = 300, MAX_OPS = 200, MAX_BODY = 1_900_000, MAX_FILE = 10_000_000;
// The queue page's own files: search lists, Fun Watch videos, artwork. Kept in KV, already compressed.
const FILE = /^(search|fun)\/[\w.-]{1,80}\.(json|webp)$/;
// The scheduled tasks the page may start, and the secret that holds each one's key. A task without a key is not started.
const TASKS = {
  trig_01WqXXjZ7htxDLW3M1cfWjSN: 'KEY_SUMMARY',
  trig_015gjMPqD4eNF13MiEpnghaB: 'KEY_PUBLISH',
  trig_01BzhvdC1G5jc5CUHAA9LjgL: 'KEY_VIDEOS',
  trig_012sfYVjwUbyDM9MfpdYUuNc: 'KEY_ARTICLES'
};

// The player page, with its manifest fetched signed in, Play started in place (play.txt), and the To Sort / Playlist bar added.
const HOME = PLAYER.replace('<link rel="manifest" href="manifest.json">', '<link rel="manifest" href="manifest.json" crossorigin="use-credentials"><script>window.PP_HEARD_URL="/api/heard"</script>')
  .replace('\nif (Q.length) load(i, false, startAt);', m => '\n' + PLAY + m)
  .replace('</body>', () => SHELL + '\n</body>');

export default {
  async fetch(req, env, ctx) {
    if (!ctx.access) return html('<!doctype html><meta name="viewport" content="width=device-width"><title>Private</title><p style="font:18px system-ui;padding:24px">This page is private. Sign-in (Cloudflare Access) is not turned on for it yet, so it shows nothing.</p>', 403);
    const url = new URL(req.url), p = url.pathname;
    try {
      if (req.method === 'POST') {
        // Only this site's own pages may write.
        if (req.headers.get('Origin') !== url.origin) return json({ error: 'origin' }, 403);
        if (p === '/api/setup/file') return await fileIn(req, env, url);
        if (+req.headers.get('Content-Length') > MAX_BODY) return json({ error: 'too big' }, 413);
        if (p === '/api/write') return await write(req, env);
        if (p === '/api/fire') return await fireTask(req, env);
        if (p === '/api/heard') return await heardAdd(req, env);
        if (p === '/api/setup/clear') { await env.DB.batch(['docs', 'pages', 'heard'].map(t => env.DB.prepare('DELETE FROM ' + t))); return json({ ok: true }); }
        if (p === '/api/setup/page') { await env.DB.prepare("INSERT INTO pages (name, body) VALUES ('queue', ?) ON CONFLICT(name) DO UPDATE SET body = excluded.body").bind(await req.text()).run(); return json({ ok: true }); }
        return json({ error: 'not found' }, 404);
      }
      if (req.method !== 'GET' && req.method !== 'HEAD') return json({ error: 'method' }, 405);
      if (p.startsWith('/a/')) return await audio(req, env, url);
      if (p.startsWith('/search/') || p.startsWith('/fun/')) return await fileOut(req, env, p.slice(1));
      switch (p) {
        case '/': case '/index.html': return html(HOME);
        case '/manifest.json': return json({ ...MANIFEST, name: 'Listening (trial)', short_name: 'Listening trial', start_url: '/', scope: '/' });
        case '/icon-192.png': return new Response(ICON192, { headers: H('image/png') });
        case '/icon-512.png': return new Response(ICON512, { headers: H('image/png') });
        case '/sw.js': return js(SW);
        case '/shim.js': return js(SHIM);
        case '/glue.js': return js(GLUE);
        case '/setup': return html(SETUP);
        case '/signin': return Response.redirect(url.origin + '/', 302);
        case '/queue': {
          const r = await env.DB.prepare("SELECT body FROM pages WHERE name = 'queue'").first();
          return r ? html(r.body) : html('<!doctype html><meta name="viewport" content="width=device-width"><p style="font:18px system-ui;padding:24px">Your queue copy is not loaded yet. <a href="/setup" target="_top">Load it</a></p>', 404);
        }
        case '/api/me': return json({ ok: true });
        case '/api/docs': return await docs(url, env);
        case '/api/heard': return await heardList(env);
      }
      return json({ error: 'not found' }, 404);
    } catch (e) {
      console.error(p, e && e.message);
      return json({ error: 'server' }, 500);
    }
  }
};

// Documents changed after ?since=, oldest change first. The stored text is passed along as it is (never parsed here:
// the free plan allows 10 ms of work per request).
async function docs(url, env) {
  const since = Math.max(0, parseInt(url.searchParams.get('since'), 10) || 0);
  const { results } = await env.DB.prepare('SELECT path, data, rev FROM docs WHERE rev > ? ORDER BY rev LIMIT ' + PAGE).bind(since).all();
  const last = results.length ? results[results.length - 1].rev : since;
  return json('{"rev":' + last + ',"more":' + (results.length === PAGE) + ',"docs":[' + results.map(r => '[' + JSON.stringify(r.path) + ',' + (r.data === null ? 'null' : r.data) + ']').join(',') + ']}');
}
// Body: [[path, document as JSON text, or null to delete], ...]. Each write gets the next revision number.
async function write(req, env) {
  const ops = await req.json();
  if (!Array.isArray(ops) || !ops.length || ops.length > MAX_OPS) return json({ error: 'ops' }, 400);
  for (const o of ops) {
    if (!Array.isArray(o) || typeof o[0] !== 'string' || !/^[\w-]+\/[^/]{1,200}$/.test(o[0]) || !(o[1] === null || typeof o[1] === 'string')) return json({ error: 'op' }, 400);
    if (o[1] !== null) try { JSON.parse(o[1]); } catch (e) { return json({ error: 'json' }, 400); }
  }
  const st = env.DB.prepare('INSERT INTO docs (path, data, rev) VALUES (?, ?, (SELECT COALESCE(MAX(rev), 0) + 1 FROM docs)) ON CONFLICT(path) DO UPDATE SET data = excluded.data, rev = excluded.rev');
  await env.DB.batch(ops.map(o => st.bind(o[0], o[1])));
  return json({ ok: true });
}
// What the player finished (the same short codes it sends to the Google Form on the current site).
async function heardAdd(req, env) {
  const b = await req.json(), id = b && b.id;
  if (typeof id !== 'string' || !id || id.length > 2000) return json({ error: 'id' }, 400);
  await env.DB.prepare('INSERT INTO heard (at, id) VALUES (?, ?)').bind(new Date().toISOString(), id).run();
  return json({ ok: true });
}
async function heardList(env) {
  const { results } = await env.DB.prepare('SELECT at, id FROM heard ORDER BY n DESC LIMIT 600').all();
  return json({ values: results.reverse().map(r => [r.at, r.id]) });
}
// JSON files arrive and leave gzipped, so the Worker never spends time on them.
async function fileIn(req, env, url) {
  const name = url.searchParams.get('name') || '', len = +req.headers.get('Content-Length');
  if (!FILE.test(name)) return json({ error: 'name' }, 400);
  if (!(len > 0 && len <= MAX_FILE)) return json({ error: 'size' }, 413);
  await env.FILES.put(name, req.body, { metadata: { tag: '"' + crypto.randomUUID() + '"' } });
  return json({ ok: true });
}
async function fileOut(req, env, name) {
  if (!FILE.test(name)) return json({ error: 'not found' }, 404);
  const { value, metadata } = await env.FILES.getWithMetadata(name, { type: 'stream' });
  if (!value) return json({ error: 'not found' }, 404);
  const tag = (metadata && metadata.tag) || '', gz = name.endsWith('.json');
  const h = H(gz ? 'application/json' : 'image/webp', tag ? { ETag: tag } : {});
  // Cloudflare can mark the tag as weak (W/) on the way out, so compare without that mark.
  if (tag && (req.headers.get('If-None-Match') || '').replace(/^W\//, '') === tag) { await value.cancel(); return new Response(null, { status: 304, headers: h }); }
  if (gz) h['Content-Encoding'] = 'gzip';
  return new Response(value, { headers: h, ...(gz ? { encodeBody: 'manual' } : {}) });
}
// Starts one of Ryan's scheduled tasks. Only the tasks in TASKS, and only once their key has been added to the Worker.
async function fireTask(req, env) {
  const b = await req.json(), id = b && b.id, key = Object.hasOwn(TASKS, id) && env[TASKS[id]];
  if (!Object.hasOwn(TASKS, id)) return json({ error: 'unknown_task' }, 400);
  if (!key) return json({ error: 'not_connected' }, 409);
  const r = await fetch('https://api.anthropic.com/v1/claude_code/routines/' + id + '/fire', {
    method: 'POST', headers: { Authorization: 'Bearer ' + key, 'anthropic-version': '2026-10-21', 'Content-Type': 'application/json' },
    body: JSON.stringify(typeof b.text === 'string' ? { text: b.text.slice(0, 2000) } : {})
  });
  if (r.ok) return json({ ok: true });
  console.error('fire', TASKS[id], r.status);
  return json({ error: r.status === 429 ? 'too_many_starts' : r.status === 401 || r.status === 403 ? 'key_refused' : 'task_error_' + r.status }, 502);
}
// Recordings, with byte ranges passed through so skipping works.
async function audio(req, env, url) {
  const name = url.pathname.slice(3);
  if (!/^[\w%.~-]+\.(mp3|m4a|json)$/.test(name)) return json({ error: 'not found' }, 404);
  const h = new Headers(); for (const k of ['Range', 'If-Range', 'If-None-Match', 'If-Modified-Since']) { const v = req.headers.get(k); if (v) h.set(k, v); }
  const r = await fetch(env.AUDIO_BASE + 'a/' + name + url.search, { method: req.method, headers: h });
  const out = new Headers({ 'Cache-Control': 'private, max-age=600', 'X-Content-Type-Options': 'nosniff' });
  for (const k of ['Content-Type', 'Content-Length', 'Content-Range', 'Accept-Ranges', 'ETag', 'Last-Modified']) { const v = r.headers.get(k); if (v) out.set(k, v); }
  return new Response(r.body, { status: r.status, headers: out });
}
