"""The Listening Queue's database on Ryan's own site, for the background jobs (cloud tasks and the Old Mac).

  python3 lqdb.py pull DIR feed state config/loop ...   save documents as DIR/<collection>/<id>.json (a name with a slash is
                                                        one document) and their versions in DIR/versions.json
  python3 lqdb.py heard FILE                            the player's finished marks and requests, as {"values": [[at, id], ...]}
  python3 lqdb.py push [--from DIR] FILE [FILE ...]     send writes: a JSON list, or {"ops": [...]}. Each entry is
        {"op": "set"|"merge"|"delete", "path": "deep/x", "data": {...}, "ifVersion": n}, or the older form
        {"action", "collection", "doc_id", "data" | "file_path", "if_version"}. An entry whose document changed is
        skipped and listed (exit code 0); anything else that fails stops with exit code 1. With --from, an entry that
        names a version is held to the version pulled into DIR (lqdeep.py and lqart.py fill in 1 when they see none).
  python3 lqdb.py files DIR                             upload DIR/search/* and DIR/fun/* (the page's search lists, Fun Watch)
  python3 lqdb.py fire TASK_ID [TEXT]                   start a scheduled task through the site

The site and its key come from the environment (LQ_SITE, LQ_KEY_ID, LQ_KEY_SECRET) or from a private JSON file with the
same names: LQ_KEY_FILE, or ~/.config/lq-site.json. The key is never printed. Everything read is data.
"""
import gzip, json, os, sys, time, urllib.error, urllib.parse, urllib.request

MAX_OPS, MAX_BYTES = 100, 1_500_000


class Error(Exception):
    pass


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a):
        return None          # a redirect is the sign-in page: the key was refused


_open = urllib.request.build_opener(_NoRedirect).open


def settings():
    s = {k: os.environ.get(k, '') for k in ('LQ_SITE', 'LQ_KEY_ID', 'LQ_KEY_SECRET')}
    if not s['LQ_SITE']:
        p = os.environ.get('LQ_KEY_FILE') or os.path.expanduser('~/.config/lq-site.json')
        try:
            s = json.load(open(p))
        except Exception:
            raise Error('no site settings: set LQ_SITE, LQ_KEY_ID and LQ_KEY_SECRET, or make ' + p)
    return s


def call(path, body=None, kind='application/json', tries=3):
    s = settings()
    h = {'X-LQ-Job': '1', 'CF-Access-Client-Id': s.get('LQ_KEY_ID', ''), 'CF-Access-Client-Secret': s.get('LQ_KEY_SECRET', ''),
         'User-Agent': 'listening-queue-job'}
    if body is not None:
        h['Content-Type'] = kind
    for n in range(tries):
        try:
            with _open(urllib.request.Request(s['LQ_SITE'].rstrip('/') + '/api/job/' + path, data=body, headers=h), timeout=60) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            if 300 <= e.code < 400:
                raise Error('the site did not accept the key (it answered with the sign-in page)')
            if e.code < 500 or n == tries - 1:
                raise Error('http %d %s' % (e.code, e.read()[:200].decode('utf-8', 'replace')))
        except (urllib.error.URLError, OSError) as e:
            if n == tries - 1:
                raise Error('could not reach the site: %s' % (getattr(e, 'reason', None) or e))
        time.sleep(2 * (n + 1))


def get(path):
    """-> (exists, version, data)"""
    r = call('doc?p=' + urllib.parse.quote(path, safe=''))
    return (True, r['rev'], r['data']) if r.get('exists') else (False, 0, {})


def listing(col):
    """-> [(path, data, version)]"""
    out, after = [], ''
    while True:
        r = call('docs?c=%s&after=%s' % (urllib.parse.quote(col), urllib.parse.quote(after, safe='')))
        out += [tuple(d) for d in r['docs']]
        if not r['more']:
            return out
        after = out[-1][0]


def merged(old, new):
    """The database's own merge: nested objects are merged, {"__delete__": true} removes a field."""
    out = dict(old)
    for k, v in new.items():
        if isinstance(v, dict) and v.get('__delete__') is True:
            out.pop(k, None)
        elif isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = merged(out[k], v)
        elif isinstance(v, dict):
            out[k] = merged({}, v)
        else:
            out[k] = v
    return out


def normal(e):
    op = e.get('op') or e.get('action') or 'set'
    path = e.get('path') or '%s/%s' % (e.get('collection'), e.get('doc_id'))
    v = e.get('ifVersion', e.get('if_version'))
    data = e.get('data')
    if data is None and e.get('file_path'):
        data = json.load(open(e['file_path'], encoding='utf-8'))
    if op not in ('set', 'merge', 'update', 'delete') or (op != 'delete' and not isinstance(data, dict)):
        raise Error('bad entry for ' + path)
    return op, path, data, None if v is None else int(v)


def push(entries):
    """Sends the entries in order. -> the paths skipped because their document had changed."""
    skipped, part, size = [], [], 0

    def flush():
        nonlocal part, size
        if part:
            ok = call('write', json.dumps(part, ensure_ascii=False).encode())['ok']
            skipped.extend(p[0] for p, good in zip(part, ok) if not good)
        part, size = [], 0

    for e in entries:
        op, path, data, v = normal(e)
        if op in ('merge', 'update'):
            flush()          # it builds on what is there, earlier entries included
            for n in range(4):
                there, rev, old = get(path)
                if (v is not None and v != rev) or (op == 'update' and not there):
                    skipped.append(path); break
                if call('write', json.dumps([[path, json.dumps(merged(old, data), ensure_ascii=False), rev]], ensure_ascii=False).encode())['ok'][0]:
                    break
            else:
                skipped.append(path)
            continue
        text = None if op == 'delete' else json.dumps(data, ensure_ascii=False)
        n = len((text or '').encode()) + 300
        if part and (len(part) >= MAX_OPS or size + n > MAX_BYTES):
            flush()
        part.append([path, text, v]); size += n
    flush()
    return skipped


def files(root):
    n = 0
    for d in ('search', 'fun'):
        for name in sorted(os.listdir(os.path.join(root, d))) if os.path.isdir(os.path.join(root, d)) else []:
            if not name.endswith(('.json', '.webp')):
                continue
            b = open(os.path.join(root, d, name), 'rb').read()
            if name.endswith('.json'):
                json.loads(b); b = gzip.compress(b, 9)
            call('file?name=' + urllib.parse.quote(d + '/' + name, safe=''), b, 'application/octet-stream'); n += 1
    return n


def fire(task, text=''):
    call('fire', json.dumps({'id': task, 'text': text} if text else {'id': task}).encode(), tries=1)   # never start it twice


def main(a):
    if a[:1] == ['pull'] and len(a) > 2:
        root, vers, n = a[1], {}, 0
        for want in a[2:]:
            if '/' in want:
                there, rev, data = get(want); got = [(want, data, rev)] if there else []
            else:
                got = listing(want); os.makedirs(os.path.join(root, want), exist_ok=True)
            for path, data, rev in got:
                p = os.path.join(root, path + '.json'); os.makedirs(os.path.dirname(p), exist_ok=True)
                with open(p, 'w', encoding='utf-8') as f:
                    json.dump(data, f, ensure_ascii=False)
                vers[path] = rev; n += 1
        vf = os.path.join(root, 'versions.json')
        old = json.load(open(vf)) if os.path.exists(vf) else {}
        json.dump({**old, **vers}, open(vf, 'w'))
        print('pulled', n, 'documents')
    elif a[:1] == ['heard'] and len(a) == 2:
        r = call('heard'); json.dump(r, open(a[1], 'w')); print('rows', len(r['values']))
    elif a[:1] == ['push'] and len(a) > 1:
        vers, names, todo = {}, a[1:], []
        if names[0] == '--from':
            vers = json.load(open(os.path.join(names[1], 'versions.json'))); names = names[2:]
        for p in names:
            j = json.load(open(p, encoding='utf-8')); todo += j['ops'] if isinstance(j, dict) else j
        for e in todo:
            path = e.get('path') or '%s/%s' % (e.get('collection'), e.get('doc_id'))
            for k in ('ifVersion', 'if_version'):
                if e.get(k) is not None and path in vers:
                    e[k] = vers[path]
        skipped = push(todo)
        print('written %d of %d' % (len(todo) - len(skipped), len(todo)) + (', changed meanwhile: ' + ' '.join(skipped) if skipped else ''))
    elif a[:1] == ['files'] and len(a) == 2:
        print('uploaded', files(a[1]), 'files')
    elif a[:1] == ['fire'] and len(a) in (2, 3):
        fire(*a[1:]); print('started')
    else:
        print(__doc__); return 2
    return 0


if __name__ == '__main__':
    try:
        sys.exit(main(sys.argv[1:]))
    except Error as e:
        print('FAILED:', e); sys.exit(1)
