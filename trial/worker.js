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
import PLACE from './place.txt';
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
  trig_01Wbxdy31AdKvCjEymmYnrak: 'KEY_SUMMARY',
  trig_015gjMPqD4eNF13MiEpnghaB: 'KEY_PUBLISH',
  trig_01BzhvdC1G5jc5CUHAA9LjgL: 'KEY_VIDEOS',
  trig_012sfYVjwUbyDM9MfpdYUuNc: 'KEY_ARTICLES'
};

// The player page, with its manifest fetched signed in, Play started in place (play.txt), and the To Sort / Playlist bar added.
const HOME = PLAYER.replace('<title>Listening Player</title>', '<title>GrabEar</title>').replace('<link rel="manifest" href="manifest.json">', '<link rel="manifest" href="manifest.json" crossorigin="use-credentials"><script>window.PP_HEARD_URL="/api/heard"</script>')
  .replace('\nif (Q.length) load(i, false, startAt);', m => '\n' + PLAY + '\n' + PLACE + m)
  .replace('</body>', () => SHELL + '\n</body>');

export default {
  async fetch(req, env, ctx) {
    if (!ctx.access) return html('<!doctype html><meta name="viewport" content="width=device-width"><title>Private</title><p style="font:18px system-ui;padding:24px">This page is private. Sign-in (Cloudflare Access) is not turned on for it yet, so it shows nothing.</p>', 403);
    const url = new URL(req.url), p = url.pathname;
    try {
      if (p.startsWith('/api/job/')) return await job(req, env, url, p.slice(9));
      if (req.method === 'POST') {
        // Only this site's own pages may write.
        if (req.headers.get('Origin') !== url.origin) return json({ error: 'origin' }, 403);
        if (p === '/api/setup/file') return await fileIn(req, env, url);
        if (+req.headers.get('Content-Length') > MAX_BODY) return json({ error: 'too big' }, 413);
        if (p === '/api/write') {
          // A page holding a copy from before the last load (or from before this check) may not write: its lists are old.
          if (req.headers.get('X-Gen') !== await gen(env)) return json({ error: 'old copy' }, 409);
          return await write(req, env);
        }
        if (p === '/api/fire') return await fireTask(req, env);
        if (p === '/api/heard') return await heardAdd(req, env);
        if (p === '/api/places') return await placesAdd(req, env);
        if (p === '/api/setup/clear') { const g = crypto.randomUUID(); await env.DB.batch([...['docs', 'pages', 'heard'].map(t => env.DB.prepare('DELETE FROM ' + t)), env.DB.prepare("INSERT INTO pages (name, body) VALUES ('gen', ?)").bind(g)]); return json({ ok: true, gen: g }); }
        if (p === '/api/setup/page') { await env.DB.prepare("INSERT INTO pages (name, body) VALUES ('queue', ?) ON CONFLICT(name) DO UPDATE SET body = excluded.body").bind(await req.text()).run(); return json({ ok: true }); }
        return json({ error: 'not found' }, 404);
      }
      if (req.method !== 'GET' && req.method !== 'HEAD') return json({ error: 'method' }, 405);
      if (p.startsWith('/a/')) return await audio(req, env, url);
      if (p.startsWith('/search/') || p.startsWith('/fun/')) return await fileOut(req, env, p.slice(1));
      switch (p) {
        case '/': case '/index.html': return html(await mailForm(env) ? HOME.replace('window.PP_HEARD_URL=', 'window.PP_MAIL=1;window.PP_HEARD_URL=') : HOME);
        case '/manifest.json': return json({ ...MANIFEST, name: 'GrabEar', short_name: 'GrabEar', start_url: '/', scope: '/' });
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
        case '/api/places': return await places(url, env);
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
// Names the current load of the data. Loading a new file starts the revision numbers again, so a device whose copy carries
// another name must read everything again: its own revision number means nothing here.
async function gen(env) { const r = await env.DB.prepare("SELECT body FROM pages WHERE name = 'gen'").first(); return r ? r.body : '1'; }
async function docs(url, env) {
  const since = Math.max(0, parseInt(url.searchParams.get('since'), 10) || 0);
  const { results } = await env.DB.prepare('SELECT path, data, rev FROM docs WHERE rev > ? ORDER BY rev LIMIT ' + PAGE).bind(since).all();
  const last = results.length ? results[results.length - 1].rev : since;
  return json('{"gen":' + JSON.stringify(await gen(env)) + ',"rev":' + last + ',"more":' + (results.length === PAGE) + ',"docs":[' + results.map(r => '[' + JSON.stringify(r.path) + ',' + (r.data === null ? 'null' : r.data) + ']').join(',') + ']}');
}
function badOps(ops) {
  if (!Array.isArray(ops) || !ops.length || ops.length > MAX_OPS) return 'ops';
  for (const o of ops) {
    if (!Array.isArray(o) || typeof o[0] !== 'string' || !/^[\w-]+\/[^/]{1,200}$/.test(o[0]) || !(o[1] === null || typeof o[1] === 'string')) return 'op';
    if (!(o[2] == null || (Number.isInteger(o[2]) && o[2] >= 0))) return 'op';
    if (o[1] !== null) try { JSON.parse(o[1]); } catch (e) { return 'json'; }
  }
  return '';
}
// Body: [[path, document as JSON text, or null to delete], ...]. Each write gets the next revision number.
async function write(req, env) {
  const ops = await req.json(), bad = badOps(ops);
  if (bad) return json({ error: bad }, 400);
  const st = env.DB.prepare('INSERT INTO docs (path, data, rev) VALUES (?, ?, (SELECT COALESCE(MAX(rev), 0) + 1 FROM docs)) ON CONFLICT(path) DO UPDATE SET data = excluded.data, rev = excluded.rev');
  await env.DB.batch(ops.map(o => st.bind(o[0], o[1])));
  return json({ ok: true });
}
// The place in each episode, shared by the devices (see place.txt). d = the device's own notes as JSON text, passed along as
// they are; at = when it was heard; n = the order of arrival, so a device asks only for what is new.
async function places(url, env) {
  const since = Math.max(0, parseInt(url.searchParams.get('since'), 10) || 0);
  const { results } = await env.DB.prepare('SELECT id, at, t, d, n FROM places WHERE n > ? ORDER BY n LIMIT 1000').bind(since).all();
  return json({ n: results.length ? results[results.length - 1].n : since, rows: results.map(r => [r.id, r.at, r.t, r.d]) });
}
async function placesAdd(req, env) {
  const rows = await req.json(), now = Date.now();
  if (!Array.isArray(rows) || !rows.length || rows.length > 100 || rows.some(r => !Array.isArray(r) || !/^[\w-]{1,80}$/.test(r[0]) || !(r[1] > 0) || !(r[2] >= 0) || typeof r[3] !== 'string' || r[3].length > 6000)) return json({ error: 'places' }, 400);
  // A newer place replaces an older one; two from before places had times (at = 1): the furthest.
  const st = env.DB.prepare('INSERT INTO places (id, at, t, d, n) VALUES (?, ?, ?, ?, (SELECT COALESCE(MAX(n), 0) + 1 FROM places)) ON CONFLICT(id) DO UPDATE SET at = excluded.at, t = excluded.t, d = excluded.d, n = excluded.n WHERE excluded.at > places.at OR (excluded.at = places.at AND excluded.t > places.t)');
  await env.DB.batch(rows.map(r => st.bind(r[0], Math.min(Math.round(r[1]), now), r[2], r[3])));
  return json({ ok: true });
}
// What the player finished (the same short codes it sends to the Google Form on the current site).
async function heardAdd(req, env) {
  const b = await req.json(), id = b && b.id;
  if (typeof id === 'string' && id.startsWith('em-')) return await mailOn(id, env);
  if (typeof id !== 'string' || !id || id.length > 2000) return json({ error: 'id' }, 400);
  await env.DB.prepare('INSERT INTO heard (at, id) VALUES (?, ?)').bind(new Date().toISOString(), id).run();
  return json({ ok: true });
}
// "Send to email" in the player: a row em-{s, b, k} goes on to Ryan's Google Form, where a script of his own sends the email.
// The form's id and field are in the private document config/mailform {f, e} (pack.py --live writes it), never in this code.
// The player keeps a row it could not send and holds later finished marks behind it, so only a passing failure answers 502.
async function mailForm(env) {
  const r = await env.DB.prepare("SELECT data FROM docs WHERE path = 'config/mailform' AND data IS NOT NULL").first();
  const m = r && JSON.parse(r.data);
  return m && /^[\w-]{20,100}$/.test(m.f) && /^\d{1,20}$/.test(m.e) ? m : null;
}
async function mailOn(id, env) {
  const m = await mailForm(env);
  if (!m || id.length > 8000) { console.error('email dropped', m ? 'too long' : 'no form'); return json({ ok: true, sent: false }); }
  let status = 0;
  try {
    const r = await fetch('https://docs.google.com/forms/d/e/' + m.f + '/formResponse', { method: 'POST', redirect: 'manual', body: new URLSearchParams({ ['entry.' + m.e]: id }) });
    status = r.status;
  } catch (e) { /* no answer: status stays 0 */ }
  if (status === 200) return json({ ok: true, sent: true });
  console.error('email not passed on', status);
  return status === 0 || status === 429 || status >= 500 ? json({ error: 'form_' + status }, 502) : json({ ok: true, sent: false });
}
async function heardList(env) {
  const { results } = await env.DB.prepare('SELECT at, id FROM heard ORDER BY n DESC LIMIT 600').all();
  return json({ values: results.reverse().map(r => [r.at, r.id]) });
}
// ---- For the background jobs (tools/lqdb.py), which pass the sign-in with an Access service token. They send no Origin,
// so they must send the X-LQ-Job header instead: another website cannot make a visitor's browser send that.
async function job(req, env, url, what) {
  if (req.headers.get('X-LQ-Job') !== '1' || req.headers.get('Origin')) return json({ error: 'job header' }, 403);
  if (req.method === 'GET' && what === 'docs') {
    const c = url.searchParams.get('c') || '', after = url.searchParams.get('after') || '';
    if (!/^[\w-]{1,40}$/.test(c)) return json({ error: 'collection' }, 400);
    const { results } = await env.DB.prepare("SELECT path, data, rev FROM docs WHERE path > ? AND path < ? AND data IS NOT NULL ORDER BY path LIMIT " + PAGE)
      .bind(after.startsWith(c + '/') ? after : c + '/', c + '0').all();
    return json('{"more":' + (results.length === PAGE) + ',"docs":[' + results.map(r => '[' + JSON.stringify(r.path) + ',' + r.data + ',' + r.rev + ']').join(',') + ']}');
  }
  if (req.method === 'GET' && what === 'doc') {
    const r = await env.DB.prepare('SELECT data, rev FROM docs WHERE path = ? AND data IS NOT NULL').bind(url.searchParams.get('p') || '').first();
    return json(r ? '{"exists":true,"rev":' + r.rev + ',"data":' + r.data + '}' : '{"exists":false}');
  }
  if (req.method === 'GET' && what === 'heard') return await heardList(env);
  if (req.method !== 'POST') return json({ error: 'not found' }, 404);
  if (what === 'file') return await fileIn(req, env, url);
  if (+req.headers.get('Content-Length') > MAX_BODY) return json({ error: 'too big' }, 413);
  if (what === 'fire') return await fireTask(req, env);
  if (what === 'write') return await jobWrite(req, env);
  return json({ error: 'not found' }, 404);
}
// Body: [[path, document as JSON text or null, ifRev], ...]. ifRev: null = write whatever is there, 0 = only if there is
// no such document, n = only if it is still at that revision. Answers true or false for each.
async function jobWrite(req, env) {
  const ops = await req.json(), bad = badOps(ops);
  if (bad) return json({ error: bad }, 400);
  const next = '(SELECT COALESCE(MAX(rev), 0) + 1 FROM docs)', put = 'INSERT INTO docs (path, data, rev) VALUES (?1, ?2, ' + next + ') ON CONFLICT(path) DO UPDATE SET data = excluded.data, rev = excluded.rev';
  const any = env.DB.prepare(put), fresh = env.DB.prepare(put + ' WHERE docs.data IS NULL'), same = env.DB.prepare('UPDATE docs SET data = ?2, rev = ' + next + ' WHERE path = ?1 AND rev = ?3 AND data IS NOT NULL');
  const res = await env.DB.batch(ops.map(([p, d, v]) => v == null ? any.bind(p, d) : v === 0 ? fresh.bind(p, d) : same.bind(p, d, v)));
  return json({ ok: res.map(r => r.meta.changes > 0) });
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
