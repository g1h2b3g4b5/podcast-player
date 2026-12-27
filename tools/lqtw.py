"""Listening Queue tweets: a daily read-aloud of the posts of the X accounts Ryan follows (Tweets section).

Used by the "Listening Queue tweets (daily)" scheduled task, which downloads into DIR:
  DIR/config/xAccts.json   {list: [{h: handle, name?, top?, own?, mins?}]}      (edited in the queue's Sources tab)
      top: at most this many posts a day (the most-liked; own: his own posts' share, default 0.7).
      mins: minutes of listening a day (Ryan, Dec 8 2026). The posts with the most interactions (likes, reposts,
            quotes and replies) are kept until the time is used up, counting everything that is read: the quoted
            posts, picture descriptions and interpretations. Not a hard limit (Ryan, Dec 26 2026): while there is
            time left another post is started, and a post that is started is read to its end, however long. Takes the place of top when both are set.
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
No redundancy (Dec 1 2026): a post is read in full once across all accounts; a repost of it is dropped, and a quote of it
gets a one-line pointer ("quoted the James Lindsay post from Friday's James Lindsay tweets, the one beginning ...").
"""
import datetime as dt, hashlib, json, os, re, sys, time, urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lqart

NOW = dt.datetime.now(dt.timezone.utc)
ISO = lambda d: d.strftime('%Y-%m-%dT%H:%M:%SZ')
FIRST_HOURS = 26     # first run for an account: this far back
MAX_POSTS = 60       # per account per day
PAGES = 6            # timeline pages (about 20 posts each)
KEEP_DAYS = 15       # digests stay listed this long, counted from the day their posts are from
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
            rp = not mine or bool(t.get('reposted_by'))
            posts.append({'t': t, 'repost': rp, 'ts': when.timestamp() if when and not rp else None})
        cursor = (d.get('cursor') or {}).get('bottom')
        if old_own >= 2 or not cursor or len(posts) >= cap:
            break
        time.sleep(1)
    return posts[:cap]


HEARD_DAYS = 3        # a post read in full stays "already heard" this long, across all accounts


def snippet(c):
    w = re.sub(r'https?://\S+', '', c.get('text') or '').split()
    if not w:
        return 'the one with a picture' if c.get('media') else 'the one with no text'
    return 'the one beginning: ' + ' '.join(w[:12]).rstrip('.,;:') + ('...' if len(w) > 12 else '')


def score(t):
    """Interactions on a post: likes, reposts, quotes and replies (Ryan, Dec 8 2026)."""
    return sum(int(t.get(k) or 0) for k in ('likes', 'retweets', 'reposts', 'quotes', 'replies'))


def est_secs(t, heard):
    """A rough length, before pictures are described and interpretations written, used to choose which posts to prepare."""
    words, q, n = 0, t, 0
    while q and n < 4:
        if str(q.get('id')) not in heard:
            words += len((q.get('text') or '').split()) + 12 + 25 * len(media_of(q))
        q, n = q.get('quote'), n + 1
    return (words * 1.5 + 10) / WPM * 60     # x1.5: room for the interpretation


def fetch(D):
    """No redundancy across accounts (Ryan, Dec 1 2026): a post is read in full only once. A plain repost of a post
    already read (in any account's list today, or in the last few days) is dropped and does not take one of the
    account's daily places. A quote post or retweet chain that builds on a post already read gets a short reference
    to it ("quoted the James Lindsay post from Friday's James Lindsay tweets, the one beginning ...") and then only
    the new commentary is read. Each account's own posts are claimed first, so a post is read in full under its author."""
    accts = (lqart.load(f'{D}/config/xAccts.json', {}) or {}).get('list') or []
    feed = lqart.load(f'{D}/feed/tw.json', {}) or {}
    os.makedirs(f'{D}/img', exist_ok=True)
    day = NOW.astimezone(dt.timezone(dt.timedelta(hours=-6))).strftime('%Y-%m-%d')
    heard = {k: v for k, v in (feed.get('heard') or {}).items()
             if (NOW.date() - dt.date.fromisoformat(v.get('d') or day)).days <= HEARD_DAYS}
    out, imgs, errors, A = {}, [], {}, []

    # 1. read every timeline
    for a in accts:
        h = (a.get('h') if isinstance(a, dict) else str(a)).strip().lstrip('@')
        if not h:
            continue
        last = lqart.pdate((feed.get('last') or {}).get(h.lower())) or NOW - dt.timedelta(hours=FIRST_HOURS)
        seen = set((feed.get('seen') or {}).get(h.lower()) or [])
        top = int(a.get('top') or 0) if isinstance(a, dict) else 0
        mins = float(a.get('mins') or 0) if isinstance(a, dict) else 0.0
        try:
            raw = timeline(h, last - dt.timedelta(hours=1), seen, *((12, 260) if (top or mins) else ()))
        except Exception as e:
            errors[h] = str(e)[:140]
            continue
        name = (a.get('name') if isinstance(a, dict) else '') or (who(raw[0]['t']) if raw and not raw[0]['repost'] else h)

        def ok(t, h=h):   # his replies to other people are left out (Ryan, Nov 28)
            r = t.get('replying_to') if isinstance(t.get('replying_to'), dict) else None
            return not (r and ((t.get('author') or {}).get('screen_name') or '').lower() == h.lower() and (r.get('screen_name') or '').lower() != h.lower())
        likes = lambda p: int(p['t'].get('likes') or 0)
        for k, p in enumerate(raw):
            p['k'] = k
        cand = [p for p in raw if ok(p['t'])]
        own = sorted([p for p in cand if not p['repost']], key=likes, reverse=True)
        rps = sorted([p for p in cand if p['repost']], key=likes, reverse=True)
        # Busy accounts (Ryan, Nov 29): the day's most-liked posts, about 70% his own (quote and thread posts count as
        # his) and 30% reposts, a repost ranked by the likes of the post he reposted; short of one kind, the other fills.
        n_own = min(len(own), round(top * float(a.get('own', 0.7)))) if top else len(own)
        if mins:
            # Time limit (Ryan, Dec 8 2026): own posts and reposts together, most interactions first, until about
            # twice the minutes are chosen; build() then stops at the minutes by the real spoken length. (It was 1.3 times
            # until Dec 27 2026, when the James Lindsay posts ran out at 2:55 of 3:00: the lengths here are only rough.)
            pick, t = [], 0.0
            for p in sorted(cand, key=lambda p: score(p['t']), reverse=True):
                if t >= mins * 60 * 2:
                    break
                pick.append(p)
                t += est_secs(p['t'], heard)
            own, rps = [p for p in pick if not p['repost']], [p for p in pick if p['repost']]
            top, n_own = 0, len(own)
        A.append({'h': h, 'name': name, 'raw': raw, 'own': own, 'rps': rps, 'top': top, 'n_own': n_own, 'keep': [], 'mins': mins})

    def build_item(x, p):
        h, name, t = x['h'], x['name'], p['t']
        mine = ((t.get('author') or {}).get('screen_name') or '').lower() == h.lower()
        rep = t.get('replying_to') if isinstance(t.get('replying_to'), dict) else None
        ch = chain_of(t)
        if mine and rep:                  # a reply to himself continues his thread: not the post it answers
            ch = [c for c in ch if not c.get('parent')]
        for c in ch:
            if c['h'].lower() == h.lower():
                c['name'] = name
            prior = heard.get(c['id'])
            if prior and prior.get('item') != str(t.get('id')):
                c['heard'] = dict(prior, same=prior.get('in') == name)
            else:
                heard[c['id']] = {'n': c['name'], 'in': name, 's': snippet(c), 'd': day, 'item': str(t.get('id'))}
        x['keep'].append({'k': p['k'], 'id': str(t.get('id')), 'repost': not mine, 'thread': bool(mine and rep), 'chain': ch, 'score': score(t), 'ts': p.get('ts')})

    # 2. each account's own posts first, so a post is read in full under the account that wrote it
    for x in A:
        for p in x['own'][:x['n_own']]:
            n = dict(node(p['t']), name=x['name'])
            heard.setdefault(n['id'], {'n': x['name'], 'in': x['name'], 's': snippet(n), 'd': day, 'item': n['id']})
    for x in A:
        for p in x['own'][:x['n_own']]:
            build_item(x, p)
    # 3. then reposts, skipping any post already read in full
    for x in A:
        room = (x['top'] - len(x['keep'])) if x['top'] else None
        for p in x['rps']:
            if room is not None and room <= 0:
                break
            if str(p['t'].get('id')) in heard:
                continue                  # already read (his own quote of it, or another account's list): drop it
            build_item(x, p)
            room = None if room is None else room - 1
        if x['top']:                      # short of reposts: more of his own posts fill the places
            for p in x['own'][x['n_own']:x['n_own'] + max(0, x['top'] - len(x['keep']))]:
                build_item(x, p)

    # 4. pictures of the parts that will be read in full, and the per-account lists (oldest post first)
    for x in A:
        items = sorted(x['keep'], key=lambda i: -i['k'])
        for it in items:
            it.pop('k', None)
            for c in it['chain']:
                if c.get('heard'):
                    continue
                for k, m in enumerate(c['media']):
                    if not m.get('url'):
                        continue
                    f = f"{c['id']}-{k}.jpg"
                    m['file'] = f
                    u = re.sub(r'name=\w+', 'name=small', m['url']) if 'name=' in m['url'] else m['url'] + ('&' if '?' in m['url'] else '?') + 'name=small'
                    m['src'] = u          # the exact link that downloaded: the player shows this picture (Dec 18, 2026)
                    if not os.path.exists(f'{D}/img/{f}'):
                        try:
                            raw_img = fetch_url(u)
                            open(f'{D}/img/{f}', 'wb').write(raw_img)
                            imgs.append({'file': f'{D}/img/{f}', 'key': f, 'who': c['name'], 'alt': m.get('alt', ''), 'kind': m['kind'],
                                         'post': c['text'][:200]})
                        except Exception:
                            m['file'] = None
                            m.pop('src', None)
        out[x['h']] = {'name': x['name'], 'items': items, 'all': [str(p['t'].get('id')) for p in x['raw']], 'top': x['top'], 'of': len(x['raw'])}
        if x['mins']:
            out[x['h']]['mins'] = x['mins']
    for h in partial:
        errors.setdefault(h, 'X stopped answering partway; only the newest posts were read')
    for v in heard.values():
        v.pop('item', None)
    json.dump({'accts': out, 'errors': errors, 'at': ISO(NOW), 'heard': heard}, open(f'{D}/tw.json', 'w'))
    json.dump(imgs, open(f'{D}/img.json', 'w'))
    dup = sum(1 for v in out.values() for it in v['items'] for c in it['chain'] if c.get('heard'))
    print(f"accounts: {len(out)} | posts: {sum(len(v['items']) for v in out.values())} | already-heard posts referenced briefly: {dup} | pictures to describe: {len(imgs)} (list in {D}/img.json, write {D}/desc.json) | errors: {errors or 'none'}")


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


CENTRAL = dt.timezone(dt.timedelta(hours=-6))
DAY_START = 4         # a post from before 4 in the morning counts with the evening before it


def days_of(a):
    """The first and last day an account's posts are from. Dec 26, 2026 (Ryan: "These are tweets from yesterday but the
    date is today's"): the run is early in the morning and reads the posts since the last run, so a list is dated by
    its posts, not by when it was made. A repost shows only when the first author posted it, so a list of nothing but
    reposts takes the day before the run."""
    shift = dt.timedelta(hours=DAY_START)
    at = [dt.datetime.fromtimestamp(it['ts'], CENTRAL) for it in a['items'] if it.get('ts')] or [NOW.astimezone(CENTRAL) - dt.timedelta(hours=12)]
    ds = sorted((x - shift).date() for x in at)
    return ds[0], ds[-1]


def label_of(a):
    """Fri, Dec 25; or, after a missed run, Dec 24 to Dec 25."""
    d1, d2 = days_of(a)
    return f'{d2:%a, %b} {d2.day}' if d1 == d2 else f'{d1:%b} {d1.day} to {d2:%b} {d2.day}'


def heard_ref(c):
    """A short pointer to a post already read in full, instead of reading it again (Ryan, Dec 1 2026)."""
    hd = c['heard']
    if hd.get('same'):
        where = 'read earlier in this list'
    else:
        # hd['d'] is the morning the list was made; the list itself is named for the day before
        where = f"from {(dt.date.fromisoformat(hd['d']) - dt.timedelta(days=1)).strftime('%A')}'s {hd['in']} tweets"
    return f"the {hd['n']} post {where}, {hd['s']}"


def spoken(acct, it, desc, h=''):
    ch, me = [dict(c, name=acct) if h and c.get('h', '').lower() == h.lower() else c for c in it['chain']], acct
    cut = max((i for i, c in enumerate(ch) if c.get('heard')), default=None)
    if cut is not None:                   # builds on a post already read: point to it, read only what is new
        ref, rest = ch[cut], ch[cut + 1:]
        verb = 'responded to' if ref.get('parent') else 'quoted'
        if not rest:
            return []
        if len(rest) == 1 and not it['repost']:
            return [f'{me} {verb} {heard_ref(ref)}. {me} said: {say(rest[0], desc)}']
        out = [f'To give context to a {me} {"repost" if it["repost"] else "retweet"}: it builds on {heard_ref(ref)}.']
        for c in rest:
            out.append(f'{c["name"]} {verb} that, saying: {say(c, desc)}' if c is rest[0] else f'This was then retweeted by {c["name"]}, who said: {say(c, desc)}')
        if it['repost']:
            out.append(f'{me} reposted that.')
        return out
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


def head(a):
    n = len(a['items'])
    d1, d2 = days_of(a)
    when = f'{d2:%A}, {d2:%B} {d2.day}' if d1 == d2 else f'{d1:%A}, {d1:%B} {d1.day} to {d2:%A}, {d2:%B} {d2.day}'
    out = f'{a["name"]} on X, {n} post{"s" if n != 1 else ""} from {when}'
    if a.get('mins') and a.get('of', 0) > n:
        return out + f', the ones with the most interactions of {a["of"]}.'
    return out + (f', his most-liked of {a["of"]}.' if a.get('top') else '.')


def item_paras(name, it, desc, interp, h):
    out = [re.sub(r'\s+', ' ', x).strip() for x in spoken(name, it, desc, h)]
    note = re.sub(r'\s+', ' ', str(interp.get(it['id']) or '')).strip()
    if note:
        out.append('Interpretation: ' + note.removeprefix('Interpretation:').strip())
    return out


def fit(data, desc, interp, heard, ct):
    """Accounts with a time limit (mins): take the posts with the most interactions, one after another, for as long as
    there is time left when the next one would start, then read them oldest first. The last one taken is read to its
    end, even if that runs past the limit (Ryan, Dec 26 2026). The length counts everything that is read: quoted
    posts, pictures and interpretation. A post dropped here is no longer "already heard": another account's list that
    builds on it reads it in full instead of pointing to it."""
    dropped = set()
    for h, a in data['accts'].items():
        if not a.get('mins') or not a['items']:
            continue
        budget = a['mins'] * 60 - len(head(dict(a, of=a['of'] + 1)).split()) / WPM * 60
        cost = {id(it): (len(' '.join(item_paras(a['name'], it, desc, interp, h)).split()) + 2) / WPM * 60 for it in a['items']}
        keep, used = set(), 0.0
        for it in sorted(a['items'], key=lambda i: i.get('score', 0), reverse=True):
            if keep and used >= budget:
                break
            keep.add(id(it))
            used += cost[id(it)]
        for it in a['items']:
            if id(it) not in keep:
                dropped.update(c['id'] for c in it['chain'] if not c.get('heard'))
        a['items'] = [it for it in a['items'] if id(it) in keep]
    if not dropped:
        return
    still = {c['id'] for a in data['accts'].values() for it in a['items'] for c in it['chain'] if not c.get('heard')}
    dropped -= still
    for k in dropped:
        heard.pop(k, None)
    for a in data['accts'].values():
        for it in a['items']:
            for c in it['chain']:
                if c.get('heard') and c['id'] in dropped:
                    c.pop('heard')
                    heard.setdefault(c['id'], {'n': c['name'], 'in': a['name'], 's': snippet(c), 'd': ct.strftime('%Y-%m-%d')})


def pics_of(it):
    """Dec 18, 2026 (Ryan): the pictures of the parts of a post that are read in full, for the player to show while
    that post is read: [[link, kind, alt], ...]. Only pictures that downloaded (and so were described) are listed,
    and only from the posts after the last already-heard one, as item_paras reads them."""
    ch = it.get('chain') or []
    cut = max((i for i, c in enumerate(ch) if c.get('heard')), default=None)
    out = []
    for c in (ch[cut + 1:] if cut is not None else ch):
        for m in c.get('media') or []:
            u = m.get('src') if m.get('file') else None
            if isinstance(u, str) and u.startswith('https://pbs.twimg.com/'):
                out.append([u, m.get('kind') or 'photo', re.sub(r'\s+', ' ', str(m.get('alt') or '')).strip()[:300]])
    return out[:12]


def build(D):
    data = json.load(open(f'{D}/tw.json'))
    desc = lqart.load(f'{D}/desc.json', {}) or {}
    interp = lqart.load(f'{D}/interp.json', {}) or {}
    feed = lqart.load(f'{D}/feed/tw.json', {}) or {}
    ct = NOW.astimezone(dt.timezone(dt.timedelta(hours=-6)))
    day = ct.strftime('%Y-%m-%d')
    live = {(a.get('h') if isinstance(a, dict) else str(a)).strip().lstrip('@').lower() for a in ((lqart.load(f'{D}/config/xAccts.json', {}) or {}).get('list') or [])}
    writes, items = [], [it for it in (feed.get('items') or []) if (NOW - (lqart.pdate(it.get('pub')) or NOW)).days < KEEP_DAYS and str(it.get('x') or '').lower() in live]
    seen, last = dict(feed.get('seen') or {}), dict(feed.get('last') or {})
    heard = data.get('heard') or feed.get('heard') or {}
    fit(data, desc, interp, heard, ct)
    for h, a in data['accts'].items():
        seen[h.lower()] = (list(a['all']) + list(seen.get(h.lower()) or []))[:400]
        last[h.lower()] = data['at']
        if not a['items']:
            continue
        name = a['name']
        iid = 'b-' + hashlib.sha1(f'x:{h.lower()}:{day}'.encode()).hexdigest()[:14]
        if any(x['id'] == iid for x in items):
            iid = 'b-' + hashlib.sha1(f'x:{h.lower()}:{data["at"]}'.encode()).hexdigest()[:14]   # a second run the same day
        paras, im = [head(a)], []
        for k, it in enumerate(a['items']):
            s0 = len(paras)
            if k:
                paras.append('Next post.')
            paras += item_paras(name, it, desc, interp, h)
            pics = pics_of(it)
            if pics and len(paras) > s0 + (1 if k else 0):
                im.append([s0, len(paras), pics])   # paragraphs s0 .. len-1 (from its "Next post.") show these pictures
        n, t, rows = lqart.words(paras), 0.0, []
        for x in paras:
            rows.append([round(t), x])
            t += len(x.split()) / WPM * 60
        secs = round(n / WPM * 60)
        stamp = NOW.strftime('%Y-%m-%dT%H:%M:%S.000Z')
        writes.append({'op': 'set', 'collection': 'deep', 'doc_id': 'bf-' + iid[2:], 'data': dict({'p': rows, 'at': ISO(NOW), 'src': 'art', 'full': 1, 'dur': secs}, **({'im': im} if im else {}))})
        writes.append({'op': 'set', 'collection': 'state', 'doc_id': iid, 'data': {'s': 'later', 'at': stamp, 'm': 'f'}})
        items.append({'id': iid, 'title': f'{name} on X · {label_of(a)}', 'ch': f'{name} on X', 'pub': ISO(dt.datetime.combine(days_of(a)[1], dt.time(20), CENTRAL).astimezone(dt.timezone.utc)), 'url': f'https://x.com/{h}',
                      'desc': f'{len(a["items"])} posts read aloud, pictures described.', 'art': 1, 'tw': 1, 'x': h, 'words': n, 'dur': secs})
    os.makedirs(f'{D}/out', exist_ok=True)
    json.dump(writes, open(f'{D}/tbatch.json', 'w'))
    errs = data.get('errors') or {}
    json.dump({'items': sorted(items, key=lambda x: x.get('pub') or ''), 'seen': seen, 'last': last, 'heard': heard, 'errors': errs, 'updated': ISO(NOW)}, open(f'{D}/out/tw.json', 'w'))
    missing = [i['key'] for i in (lqart.load(f'{D}/img.json', []) or []) if not (desc.get(i['key']) or '').strip()]
    print(f'read-alouds: {len(writes) // 2} | batch: {D}/tbatch.json | feed: {D}/out/tw.json | pictures without a description: {len(missing)} | errors: {errs or "none"}')


if __name__ == '__main__':
    cmd, D = sys.argv[1], sys.argv[2].rstrip('/')
    {'fetch': fetch, 'posts': posts, 'build': build}[cmd](D)
