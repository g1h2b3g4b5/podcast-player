"""Listening Queue tweets: a daily read-aloud of the posts of the X accounts Ryan follows (Tweets section).

Used by the "Listening Queue tweets (daily)" scheduled task, which downloads into DIR:
  DIR/config/xAccts.json   {list: [{h: handle, name?}]}      (edited in the queue's Sources tab)
  DIR/feed/tw.json          {items: [...], seen: {handle: [ids]}, last: {handle: iso}}

  python3 -I lqtw.py fetch DIR
      Reads each account's timeline (api.fxtwitter.com, no X login) back to its last run (first run: 26 hours),
      leaves out the account's replies to other people, follows quote chains and the post a quoted post answered,
      and saves pictures (and video opening frames) to DIR/img/. Writes DIR/tw.json (the posts) and DIR/img.json:
      [{file, who, alt, kind}] -- the pictures for the task to describe into DIR/desc.json {file: description}.
  python3 -I lqtw.py build DIR
      Writes the spoken text: one read-aloud per account, oldest post first. Writes DIR/tbatch.json (ArtifactData
      batch: deep/bf-<hash> full read-aloud + state/b-<hash> later, m f) and DIR/out/tw.json (the new feed/tw).

Spoken shape (Ryan, Nov 28 2026): a chain is read from the furthest post outward. "To give context to a Joel Berry
retweet, here is the furthest post in the chain, from A: ..." then "This was then retweeted by B, who said: ..." and
finally "This was then retweeted by Joel Berry, who said: ...". Plain reposts are read too. Pictures are described.
"""
import datetime as dt, hashlib, json, os, re, sys, time, urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lqart

NOW = dt.datetime.now(dt.timezone.utc)
ISO = lambda d: d.strftime('%Y-%m-%dT%H:%M:%SZ')
FIRST_HOURS = 26     # first run for an account: this far back
MAX_POSTS = 60       # per account per day
PAGES = 6            # timeline pages (about 20 posts each)
KEEP_DAYS = 14       # digests stay listed this long
WPM = 165
API = 'https://api.fxtwitter.com'


def fetch_url(url, limit=8 << 20):
    req = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0'})
    for attempt in range(1, 7):   # fxtwitter answers 404 now and then; a retry usually works
        try:
            with urllib.request.urlopen(req, timeout=40) as r:
                return r.read(limit)
        except Exception:
            if attempt == 6:
                raise
            time.sleep(2 * attempt)


def jget(url):
    return json.loads(fetch_url(url))


_status = {}


def status(tid):
    """A post by id (with its quote), or None."""
    if tid not in _status:
        try:
            _status[tid] = jget(f'{API}/status/{tid}').get('tweet')
        except Exception:
            _status[tid] = None
    return _status[tid]


def who(t):
    return lqart._say_name(((t or {}).get('author') or {}).get('name') or ((t or {}).get('author') or {}).get('screen_name'))


def media_of(t):
    out = []
    for m in ((t.get('media') or {}).get('all') or []):
        k = m.get('type') or 'photo'
        if k == 'photo':
            out.append({'kind': 'photo', 'url': m.get('url'), 'alt': m.get('altText') or m.get('alt_text') or ''})
        else:
            out.append({'kind': 'video' if k == 'video' else 'gif', 'url': m.get('thumbnail_url'), 'dur': m.get('duration') or 0})
    return out


def card_of(t):
    c = t.get('embed_card') or {}
    a = t.get('article') or {}
    if a.get('title'):
        return {'article': lqart.plain(a.get('title')), 'preview': lqart.plain(a.get('preview_text') or '')[:600]}
    title = c.get('title') if isinstance(c, dict) else None
    if title:
        return {'link': lqart.plain(title)[:200], 'site': (c.get('domain') or c.get('vanity_url') or '') if isinstance(c, dict) else ''}
    return None


LIST_ITEM = re.compile(r'^\s*(?:[-\u2013\u2014\u2022*\u25aa\u25e6\u00b7]|\d{1,3}[.)])\s+')
LIST_KEEP, LIST_MIN = 3, 6   # a list of 6+ lines is read as its first 3 items plus a count


def shorten_lists(raw):
    """Bulleted or numbered lines get a full stop each (so the voice pauses); long lists keep only their first items."""
    lines, out, i = (raw or '').split('\n'), [], 0
    while i < len(lines):
        if not LIST_ITEM.match(lines[i]):
            out.append(lines[i]); i += 1
            continue
        j = i
        while j < len(lines) and (LIST_ITEM.match(lines[j]) or not lines[j].strip()):
            j += 1
        items = [LIST_ITEM.sub('', x).strip().rstrip('.;,') + '.' for x in lines[i:j] if x.strip()]
        if len(items) >= LIST_MIN:
            items = items[:LIST_KEEP] + [f'And {len(items) - LIST_KEEP} more items in the list.']
        out += items
        i = j
    return '\n'.join(out)


MONEY = re.compile(r'\$(\d[\d,]*(?:\.\d+)?)\s?([KkMmBbTt])\b')
MONEY_WORD = {'k': 'thousand', 'm': 'million', 'b': 'billion', 't': 'trillion'}


def node(t):
    return {'id': str(t.get('id')), 'name': who(t), 'h': ((t.get('author') or {}).get('screen_name') or ''),
            'text': lqart._tweet_text(shorten_lists(t.get('text') or '')), 'media': media_of(t), 'card': card_of(t),
            'reply': ((t.get('replying_to') or {}).get('status') if isinstance(t.get('replying_to'), dict) else None) or t.get('replying_to_status')}


def chain_of(t):
    """[furthest, ..., t]: the quoted posts (up to 3 levels), plus the post the furthest one answered."""
    ch = [node(t)]
    q = t.get('quote')
    while q and len(ch) < 4:
        full = status(str(q.get('id'))) if not q.get('quote') else q   # the timeline gives only one level of quote
        q = full or q
        ch.append(node(q))
        q = q.get('quote')
    ch.reverse()
    par = ch[0].get('reply')
    if par and re.fullmatch(r'\d{6,}', str(par)):
        p = status(str(par))
        if p:
            n = node(p)
            n['parent'] = True
            ch.insert(0, n)
    return ch


partial = []


def timeline(h, since, seen, pages=PAGES, cap=MAX_POSTS):
    posts, cursor = [], None
    for _ in range(pages):
        url = f'{API}/2/profile/{h}/statuses?count=20' + (f'&cursor={urllib.request.quote(cursor)}' if cursor else '')
        d = None
        for wait in (0, 20, 45):           # fxtwitter sometimes refuses for a while: wait and try again
            time.sleep(wait)
            try:
                d = jget(url)
                break
            except Exception:
                pass
        if d is None:
            if not posts:
                raise RuntimeError('X timeline could not be read')
            partial.append(h)
            break                         # a later page failed: keep what was read
        rs = d.get('results') or []
        if not rs:
            break
        old_own = 0
        for t in rs:
            tid = str(t.get('id'))
            mine = ((t.get('author') or {}).get('screen_name') or '').lower() == h.lower()
            when = lqart.pdate(t.get('created_at')) or (dt.datetime.fromtimestamp(t['created_timestamp'], dt.timezone.utc) if t.get('created_timestamp') else None)
            if mine and when and when < since:
                old_own += 1
                continue
            if tid in seen or any(p['t'].get('id') == t.get('id') for p in posts):
                continue
            posts.append({'t': t, 'repost': not mine or bool(t.get('reposted_by'))})
        cursor = (d.get('cursor') or {}).get('bottom')
        if old_own >= 2 or not cursor or len(posts) >= cap:
            break
        time.sleep(1)
    return posts[:cap]


def fetch(D):
    accts = (lqart.load(f'{D}/config/xAccts.json', {}) or {}).get('list') or []
    feed = lqart.load(f'{D}/feed/tw.json', {}) or {}
    os.makedirs(f'{D}/img', exist_ok=True)
    out, imgs, errors = {}, [], {}
    for a in accts:
        h = (a.get('h') if isinstance(a, dict) else str(a)).strip().lstrip('@')
        if not h:
            continue
        last = lqart.pdate((feed.get('last') or {}).get(h.lower())) or NOW - dt.timedelta(hours=FIRST_HOURS)
        seen = set((feed.get('seen') or {}).get(h.lower()) or [])
        top = int(a.get('top') or 0) if isinstance(a, dict) else 0
        try:
            raw = timeline(h, last - dt.timedelta(hours=1), seen, *((12, 260) if top else ()))
        except Exception as e:
            errors[h] = str(e)[:140]
            continue
        keep = None
        if top:
            # Busy accounts (Ryan, Nov 29: James Lindsay 10 a day, Cody Libolt 5): only the day's most-liked posts,
            # about 70% his own posts (quote posts and thread posts count as his) and 30% reposts. A repost is ranked
            # by the liked count of the post he reposted. Short of one kind, the other fills the places.
            def ok(t):
                r = t.get('replying_to') if isinstance(t.get('replying_to'), dict) else None
                return not (r and ((t.get('author') or {}).get('screen_name') or '').lower() == h.lower() and (r.get('screen_name') or '').lower() != h.lower())
            cand = [p for p in raw if ok(p['t'])]
            likes = lambda p: int(p['t'].get('likes') or 0)
            own = sorted([p for p in cand if not p['repost']], key=likes, reverse=True)
            rps = sorted([p for p in cand if p['repost']], key=likes, reverse=True)
            n_own = round(top * float(a.get('own', 0.7)))
            n_own = min(len(own), max(n_own, top - len(rps)))
            keep = {id(p) for p in own[:n_own] + rps[:top - n_own]}
        quoted = {str((p['t'].get('quote') or {}).get('id')) for p in raw if p['t'].get('quote') and (keep is None or id(p) in keep)}
        items = []
        for p in reversed(raw):           # oldest first
            if p['repost'] and not p['t'].get('quote') and str(p['t'].get('id')) in quoted:
                continue                  # he reposted it and also quoted it: read it once, with his comment
            t = p['t']
            if keep is not None and id(p) not in keep:
                continue
            mine = ((t.get('author') or {}).get('screen_name') or '').lower() == h.lower()
            rep = t.get('replying_to') if isinstance(t.get('replying_to'), dict) else None
            if mine and rep and (rep.get('screen_name') or '').lower() != h.lower():
                continue                  # his replies to other people are left out (Ryan, Nov 28)
            ch = chain_of(t)
            if mine and rep:              # a reply to himself continues his thread: not the post it answers
                ch = [c for c in ch if not c.get('parent')]
            items.append({'id': str(t.get('id')), 'repost': not mine, 'thread': bool(mine and rep), 'chain': ch})
            for c in ch:
                for k, m in enumerate(c['media']):
                    if not m.get('url'):
                        continue
                    f = f"{c['id']}-{k}.jpg"
                    m['file'] = f
                    if not os.path.exists(f'{D}/img/{f}'):
                        try:
                            u = re.sub(r'name=\w+', 'name=small', m['url']) if 'name=' in m['url'] else m['url'] + ('&' if '?' in m['url'] else '?') + 'name=small'
                            raw_img = fetch_url(u)
                            open(f'{D}/img/{f}', 'wb').write(raw_img)
                            imgs.append({'file': f'{D}/img/{f}', 'key': f, 'who': c['name'], 'alt': m.get('alt', ''), 'kind': m['kind'],
                                         'post': c['text'][:200]})
                        except Exception:
                            m['file'] = None
        name = (a.get('name') if isinstance(a, dict) else '') or (who(raw[0]['t']) if raw and not raw[0]['repost'] else h)
        out[h] = {'name': name, 'items': items, 'all': [str(p['t'].get('id')) for p in raw], 'top': top, 'of': len(raw)}
    for h in partial:
        errors.setdefault(h, 'X stopped answering partway; only the newest posts were read')
    json.dump({'accts': out, 'errors': errors, 'at': ISO(NOW)}, open(f'{D}/tw.json', 'w'))
    json.dump(imgs, open(f'{D}/img.json', 'w'))
    print(f"accounts: {len(out)} | posts: {sum(len(v['items']) for v in out.values())} | pictures to describe: {len(imgs)} (list in {D}/img.json, write {D}/desc.json) | errors: {errors or 'none'}")


def media_words(c, desc):
    out = []
    for m in c['media']:
        d = (desc.get(m.get('file') or '') or '').strip().rstrip('.')
        if m['kind'] == 'photo':
            out.append(f'It includes a picture: {d}.' if d else (f'It includes a picture described as: {lqart.plain(m["alt"])}.' if m.get('alt') else 'It includes a picture.'))
        else:
            mins = round((m.get('dur') or 0) / 60)
            length = f', about {mins} minute{"s" if mins != 1 else ""} long' if mins >= 1 else ''
            out.append(f'It includes a video{length}' + (f'; its opening frame shows {d[0].lower() + d[1:]}.' if d else '.'))
    cd = c.get('card')
    if cd and cd.get('article'):
        out.append(f'It is an X article titled {cd["article"]}.' + (f' It begins: {cd["preview"]}' if cd.get('preview') else ''))
    elif cd and cd.get('link'):
        out.append(f'It links to {cd["link"]}' + (f', on {cd["site"]}.' if cd.get('site') else '.'))
    return ' '.join(out)


def say(c, desc):
    body = MONEY.sub(lambda x: f'${x.group(1)} {MONEY_WORD[x.group(2).lower()]}', c['text'] or '')
    m = media_words(c, desc)
    return (body + (' ' if body and m else '') + m).strip() or '(no text)'


def spoken(acct, it, desc, h=''):
    ch, me = [dict(c, name=acct) if h and c.get('h', '').lower() == h.lower() else c for c in it['chain']], acct
    if len(ch) == 1:
        c = ch[0]
        if it['repost']:
            return [f'{me} reposted this from {c["name"]}: {say(c, desc)}']
        if it['thread']:
            return [f'{me} continued his thread: {say(c, desc)}']
        return [f'{me} posted: {say(c, desc)}']
    kind = 'repost' if it['repost'] else 'retweet'
    first = ch[0]
    out = [f'To give context to a {me} {kind}, here is the furthest post in the chain, from {first["name"]}: {say(first, desc)}']
    for prev, c in zip(ch, ch[1:]):
        if prev.get('parent'):
            verb = 'followed up by' if prev['name'] == c['name'] else 'replied to by'
            out.append(f'This was then {verb} {c["name"]}, who said: {say(c, desc)}')
        else:
            out.append(f'This was then retweeted by {c["name"]}, who said: {say(c, desc)}')
    if it['repost']:
        out.append(f'{me} reposted that.')
    return out


def posts(D):
    """Write W/posts.json: each post as it will be read aloud (picture descriptions included), for the interpretation step."""
    data, desc = json.load(open(f'{D}/tw.json')), lqart.load(f'{D}/desc.json', {}) or {}
    out = [{'key': it['id'], 'acct': a['name'], 'text': ' '.join(re.sub(r'\s+', ' ', x).strip() for x in spoken(a['name'], it, desc, h))}
           for h, a in data['accts'].items() for it in a['items']]
    json.dump(out, open(f'{D}/posts.json', 'w'), ensure_ascii=False, indent=1)
    print(f'posts: {len(out)} (list in {D}/posts.json, write {D}/interp.json as {{key: interpretation or ""}})')


def build(D):
    data = json.load(open(f'{D}/tw.json'))
    desc = lqart.load(f'{D}/desc.json', {}) or {}
    interp = lqart.load(f'{D}/interp.json', {}) or {}
    feed = lqart.load(f'{D}/feed/tw.json', {}) or {}
    ct = NOW.astimezone(dt.timezone(dt.timedelta(hours=-6)))
    day = ct.strftime('%Y-%m-%d')
    label = ct.strftime('%a, %b ') + str(ct.day)
    live = {(a.get('h') if isinstance(a, dict) else str(a)).strip().lstrip('@').lower() for a in ((lqart.load(f'{D}/config/xAccts.json', {}) or {}).get('list') or [])}
    writes, items = [], [it for it in (feed.get('items') or []) if (NOW - (lqart.pdate(it.get('pub')) or NOW)).days < KEEP_DAYS and str(it.get('x') or '').lower() in live]
    seen, last = dict(feed.get('seen') or {}), dict(feed.get('last') or {})
    for h, a in data['accts'].items():
        seen[h.lower()] = (list(a['all']) + list(seen.get(h.lower()) or []))[:400]
        last[h.lower()] = data['at']
        if not a['items']:
            continue
        name = a['name']
        iid = 'b-' + hashlib.sha1(f'x:{h.lower()}:{day}'.encode()).hexdigest()[:14]
        if any(x['id'] == iid for x in items):
            iid = 'b-' + hashlib.sha1(f'x:{h.lower()}:{data["at"]}'.encode()).hexdigest()[:14]   # a second run the same day
        paras = [f'{name} on X, {len(a["items"])} post{"s" if len(a["items"]) != 1 else ""} from {ct.strftime("%A")}, {ct.strftime("%B")} {ct.day}' + (f', his most-liked of {a["of"]}.' if a.get('top') else '.')]
        for k, it in enumerate(a['items']):
            if k:
                paras.append('Next post.')
            paras += [re.sub(r'\s+', ' ', x).strip() for x in spoken(name, it, desc, h)]
            note = re.sub(r'\s+', ' ', str(interp.get(it['id']) or '')).strip()
            if note:
                paras.append('Interpretation: ' + note.removeprefix('Interpretation:').strip())
        n, t, rows = lqart.words(paras), 0.0, []
        for x in paras:
            rows.append([round(t), x])
            t += len(x.split()) / WPM * 60
        secs = round(n / WPM * 60)
        stamp = NOW.strftime('%Y-%m-%dT%H:%M:%S.000Z')
        writes.append({'op': 'set', 'collection': 'deep', 'doc_id': 'bf-' + iid[2:], 'data': {'p': rows, 'at': ISO(NOW), 'src': 'art', 'full': 1, 'dur': secs}})
        writes.append({'op': 'set', 'collection': 'state', 'doc_id': iid, 'data': {'s': 'later', 'at': stamp, 'm': 'f'}})
        items.append({'id': iid, 'title': f'{name} on X · {label}', 'ch': f'{name} on X', 'pub': ISO(NOW), 'url': f'https://x.com/{h}',
                      'desc': f'{len(a["items"])} posts read aloud, pictures described.', 'art': 1, 'tw': 1, 'x': h, 'words': n, 'dur': secs})
    os.makedirs(f'{D}/out', exist_ok=True)
    json.dump(writes, open(f'{D}/tbatch.json', 'w'))
    errs = data.get('errors') or {}
    json.dump({'items': sorted(items, key=lambda x: x.get('pub') or ''), 'seen': seen, 'last': last, 'errors': errs, 'updated': ISO(NOW)}, open(f'{D}/out/tw.json', 'w'))
    missing = [i['key'] for i in (lqart.load(f'{D}/img.json', []) or []) if not (desc.get(i['key']) or '').strip()]
    print(f'read-alouds: {len(writes) // 2} | batch: {D}/tbatch.json | feed: {D}/out/tw.json | pictures without a description: {len(missing)} | errors: {errs or "none"}')


if __name__ == '__main__':
    cmd, D = sys.argv[1], sys.argv[2].rstrip('/')
    {'fetch': fetch, 'posts': posts, 'build': build}[cmd](D)
