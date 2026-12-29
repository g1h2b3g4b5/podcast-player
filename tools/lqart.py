"""Listening Queue articles: blog posts read aloud in full, or as an audio summary.

Used by the "Listening Queue audio summaries" scheduled task, which downloads the queue's database into DIR.

  python3 -I lqart.py feeds DIR
      Looks up newly added blogs (DIR/config/blogSubs.json), drops removed ones, reads every blog's feed and, when
      anything changed, writes DIR/out/blogs.json (the new config/blogs document) and DIR/out/art.json (the new
      feed/art document). Its last output line starts with "FEEDS CHANGED" or "FEEDS UNCHANGED".

  needs(DIR, have) is called by lqdeep.py prep. It picks the posts that need audio: posts set aside in the queue
  (state/<id> = {s: later, m: f | s | b}; m says which version: f = read in full, s = summary, b = both) and requests
  from the player's drop-box sheet (DIR/loop.json rows "s-<id>" and "f-<id>"). It fetches each post's text and
  returns the entries for need.json plus the state writes for player requests.

A post "b-<hash>" has up to two documents in the deep collection, both in the usual shape {p: [[secs, text], ...]}:
deep/b-<hash> is its summary; deep/bf-<hash> is its full text, paragraph by paragraph (full: 1). The audio
publisher reads both aloud like any other summary (a/b-<hash>.mp3 and a/bf-<hash>.mp3).
"""
import datetime as dt, email.utils, glob, hashlib, html, json, os, re, sys, time, unicodedata, urllib.error, urllib.parse, urllib.request
import xml.etree.ElementTree as ET
from html.parser import HTMLParser

NOW = dt.datetime.now(dt.timezone.utc)
ISO = lambda d: d.strftime('%Y-%m-%dT%H:%M:%SZ')
DAYS = 14           # posts newer than this are listed
PER_BLOG = 10       # at most this many posts per blog
KEEP_DAYS = 21      # a listed post stays this long even after it leaves the blog's feed
DONE_HOURS = 24     # a post he finished or removed leaves feed/art this long after (the page's Undo still works until then)
FT_DAYS = 4         # the feed's text of a post is kept this many days (feed/art item 'ft'), for posts that leave the feed's first page
FT_WORDS = 3000     # at most this many words of it
WPM = 165           # read-aloud speed, for the estimated length
MIN_WORDS = 120     # fewer words than this is only a teaser, not the post
SHORT_WORDS = 40    # a post read from its own web page may be this short (Not the Bee briefs)
MAX_WORDS = 9000    # longer posts are read up to here
SUM_WORDS = 550     # one summary paragraph per this many words
ART_MAX = 230 * 1024    # feed/art is one database document, and a document over 256 KiB is refused: stay under this
DESC_SHORT = 100    # when feed/art is too big, older posts' descriptions are cut to this many characters
DONE = {'done', 'listened', 'removed'}
UA = {'User-Agent': 'Mozilla/5.0 (compatible; ListeningQueue/1.0; feed reader)', 'Accept': '*/*'}


def load(path, default=None):
    try:
        d = json.load(open(path))
        return d.get('data', d) if isinstance(d, dict) and set(d) >= {'data'} and len(d) <= 3 else d
    except Exception:
        return default


def version(path):
    try:
        d = json.load(open(path))
        return d.get('version') if isinstance(d, dict) else None
    except Exception:
        return None


def norm(s):
    return str(s or '').strip().lower()


def pdate(s):
    s = str(s or '').strip()
    if not s:
        return None
    try:
        d = dt.datetime.fromisoformat(s.replace('Z', '+00:00'))
    except Exception:
        try:
            d = email.utils.parsedate_to_datetime(s)
        except Exception:
            return None
    return d.replace(tzinfo=dt.timezone.utc) if d.tzinfo is None else d.astimezone(dt.timezone.utc)


def get(url, limit=4 << 20, headers=None):
    if url.startswith('http://'):   # the cloud's network only lets https through; http stays for a site without it
        try:
            return get('https://' + url[7:], limit, headers)
        except Exception:
            pass
    req = urllib.request.Request(url, headers=headers or UA)
    for attempt in (1, 2):          # one more try after a dropped connection
        try:
            with urllib.request.urlopen(req, timeout=40) as r:
                raw = r.read(limit)
                return raw, r.geturl(), (r.headers.get_content_charset() or 'utf-8')
        except urllib.error.HTTPError:
            raise
        except Exception:
            if attempt == 2:
                raise
            time.sleep(3)


def text_of(raw, cs='utf-8'):
    try:
        return raw.decode(cs, 'replace')
    except Exception:
        return raw.decode('utf-8', 'replace')


# ---------- HTML to paragraphs ----------
SKIP = {'script', 'style', 'noscript', 'nav', 'footer', 'aside', 'form', 'figure', 'figcaption', 'svg', 'button',
        'iframe', 'select', 'template', 'head', 'header', 'sup', 'audio', 'video', 'table'}
BLOCK = {'p', 'li', 'h1', 'h2', 'h3', 'h4', 'h5', 'h6', 'blockquote', 'pre', 'div', 'section', 'article', 'main',
         'ul', 'ol', 'br', 'hr', 'td', 'tr', 'dd', 'dt'}
VOID = {'br', 'hr', 'img', 'input', 'meta', 'link', 'source', 'wbr', 'area', 'base', 'col', 'embed', 'track'}
JUNK = re.compile(r'(comment|share|social|related|sidebar|subscribe|newsletter|promo|advert|footer|byline|author-bio|'
                  r'breadcrumb|cookie|popup|modal|paywall|signup|sign-up|tags?-list|post-meta|wp-block-buttons)', re.I)


# A page wrapper whose name only mentions a junk word ("content-sidebar-wrap" on Lifeway Research holds the post and
# the sidebar) is not junk itself: its sidebar child is skipped on its own.
WRAPPER = re.compile(r'(wrap|content|container|layout|inner|main|body|site)', re.I)


def is_junk(names):
    return any(JUNK.search(t) and not WRAPPER.search(t) for t in names.split())


class Paras(HTMLParser):
    """Collects readable paragraphs. With want_article, only text inside the page's <article> (or <main>) counts
    when the page has one."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.skip, self.stack, self.buf = 0, [], []
        self.out = []            # (in_article, text)
        self.art = 0

    def flush(self):
        t = re.sub(r'\s+', ' ', ''.join(self.buf)).strip()
        self.buf = []
        if t:
            self.out.append((self.art > 0, t))

    def handle_starttag(self, tag, attrs):
        if tag in VOID:
            if tag in ('br', 'hr'):
                self.flush()
            return
        a = dict(attrs)
        junk = tag in SKIP or is_junk((a.get('class') or '') + ' ' + (a.get('id') or '')) and tag in ('div', 'section', 'ul', 'p', 'span')
        if tag in BLOCK:
            self.flush()
        # A <div role="article" aria-label="Article content"> (Not the Bee) is the post body too.
        isart = tag in ('article', 'main') or (a.get('role') == 'article' and 'content' in ((a.get('class') or '') + ' ' + (a.get('aria-label') or '')).lower())
        self.stack.append((tag, junk, isart))
        if junk:
            self.skip += 1
        if isart:
            self.art += 1

    def handle_endtag(self, tag):
        if tag in VOID:
            return
        for k in range(len(self.stack) - 1, -1, -1):
            if self.stack[k][0] == tag:
                if tag in BLOCK:
                    self.flush()
                for t, junk, art in self.stack[k:]:
                    self.skip -= junk
                    self.art -= art
                del self.stack[k:]
                break

    def handle_data(self, d):
        if not self.skip:
            self.buf.append(d)


BOILER = re.compile(r'^(share( this)?|subscribe|sign up|read more|continue reading|leave a (comment|reply)|related( posts)?|'
                    r'tags?:|posted (in|on)|filed under|click here|photo( credit)?:|image:|advertisement|loading|'
                    r'thanks for reading|this post is for paid subscribers|listen to this (article|post)).{0,80}$|^the post .{1,200} appeared first on .{1,80}$', re.I)


# Lines that mark the end of a post's body on the page (Not the Bee's video plug and next/previous links).
END = re.compile(r'^(watch our latest video\W*|keep up with our latest videos\b.{0,60}|← previous|next →|trending articles)$', re.I)


# Letters and digits typed as look-alike symbols ("fancy bold" 𝗗𝗢 𝗡𝗢𝗧, circled Ⓐ, full-width Ａ). They show as styled
# text but are separate characters the voice cannot read as words, so they are turned back into plain ones.
FANCY = re.compile('[\U0001D400-\U0001D7FF\uFF01-\uFF5E\u2460-\u24FF\U0001F100-\U0001F1AD]')


def plain(t):
    return FANCY.sub(lambda m: unicodedata.normalize('NFKC', m.group(0)), t or '')


def clean(t):
    t = plain(html.unescape(t))
    t = re.sub(r'https?://\S+', '', t)
    t = re.sub(r'\[\s*\d+\s*\]|\[(edit|citation needed)\]', '', t)
    t = t.replace(' ', ' ').replace('​', '')
    return re.sub(r'\s+', ' ', t).strip()


# ---------- Embedded tweets ----------
# Not the Bee embeds tweets as <tweet-embed id="..."> with no text in the page; other blogs use X's
# <blockquote class="twitter-tweet">. Both are replaced with the tweet read aloud: the quoted tweet first, then
# "This was then quoted by ..., who said ...". Full text from api.fxtwitter.com (long posts included), falling back
# to X's public embed data (cdn.syndication.twimg.com, cut at about 280 characters). No X login is needed.
TWEET_TAG = re.compile(r'<tweet-embed\b[^>]*?\bid=["\']?(\d{6,})[^>]*>(?:\s*</tweet-embed>)?', re.I)
TWEET_BQ = re.compile(r'<blockquote[^>]*class=["\'][^"\']*twitter-tweet[^"\']*["\'][^>]*>.*?</blockquote>', re.I | re.S)
TWEET_ID = re.compile(r'(?:twitter|x)\.com/\w+/status(?:es)?/(\d{6,})', re.I)
_tweets = {}


def _say_name(n):
    n = re.sub(r'[\U0001F000-\U0001FFFF☀-➿️‍]', '', plain(n))   # emoji and flags
    return re.sub(r'\s+', ' ', n).strip(' |·-') or 'someone'


# A line of a post that only plugs the account: subscribe, follow, newsletter, "... here: <link>", send us tips.
PROMO = re.compile(r'\b(subscribe|follow (us|me)\b|newsletter|sign up|join (us|our|my)\b|send (them|it|tips?|us)\b|download (our|the) app|'
                   r'donate|support (us|our|my)\b|link in (bio|profile)|turn on notifications)|\bhere\s*:?\s*(https?://\S+)?\s*$', re.I)
LINK = re.compile(r'https?://\S+')
TAGS_ONLY = re.compile(r'(\s*([@#]\w+|https?://\S+|h/t|via|cc:?|[^\w\s]))+\s*', re.I)


def _drop_promo(t):
    """Cut the plugs at the end of a post ("subscribe here: ...", "follow us on ...") and a closing line of only
    @names, #tags and links. The cut starts at a plug line only when what follows is mostly plugs too and has no long
    line, and the opening line is always kept, so the post's own words are not lost."""
    lines = [x.strip() for x in t.split('\n') if x.strip()]
    while len(lines) > 1 and TAGS_ONLY.fullmatch(lines[-1]):
        lines.pop()
    promo = [bool(PROMO.search(x)) for x in lines]
    for i in range(1, len(lines)):
        tail = range(i, len(lines))
        if promo[i] and sum(promo[j] for j in tail) * 2 >= len(tail) and all(promo[j] or len(LINK.sub('', lines[j]).split()) <= 30 for j in tail):
            lines = lines[:i]
            break
    return '\n'.join(lines)


def _tweet_text(t):
    t = _drop_promo(plain(t))
    t = re.sub(r'https?://t\.co/\S+', '', t)
    t = re.sub(r'^\s*(@\w+\s+)+', '', t)          # the @names X puts at the start of a reply (hidden on X itself)
    t = re.sub(r'(^|\s)@(\w+)', r'\1\2', LINK.sub('', t))
    t = re.sub(r'[\U0001F000-\U0001FFFF\u2600-\u27BF\uFE0F\u200D\u2B00-\u2BFF]', '', t)
    return re.sub(r'\s+', ' ', t).strip()


def _media_note(kinds):
    if not kinds:
        return ''
    v, p = kinds.count('video'), kinds.count('photo') + kinds.count('gif')
    parts = ([f'{v} videos' if v > 1 else 'a video'] if v else []) + ([f'{p} pictures' if p > 1 else 'a picture'] if p else [])
    return ' It includes ' + ' and '.join(parts) + '.'


def fetch_tweet(tid):
    """{'name', 'text', 'media': [kinds], 'quote': same or None}, or None."""
    if tid in _tweets:
        return _tweets[tid]
    out = None
    try:
        raw, _, _ = get('https://api.fxtwitter.com/status/' + tid, 1 << 20)
        conv = lambda t: t and {'name': _say_name((t.get('author') or {}).get('name')), 'text': _tweet_text(t.get('text')),
                               'media': [m.get('type', 'photo') for m in ((t.get('media') or {}).get('all') or [])],
                               'quote': conv(t.get('quote')), 'reply': str(t.get('replying_to_status') or '')}
        out = conv(json.loads(raw).get('tweet'))
    except Exception:
        pass
    if not out or not out['text'] and not out['media']:
        try:
            raw, _, _ = get(f'https://cdn.syndication.twimg.com/tweet-result?id={tid}&lang=en&token=4', 1 << 20)
            conv = lambda t: t and t.get('text') is not None and {'name': _say_name((t.get('user') or {}).get('name')), 'text': _tweet_text(t.get('text')),
                                    'media': [m.get('type', 'photo') for m in (t.get('mediaDetails') or [])], 'quote': conv(t.get('quoted_tweet')), 'reply': str(t.get('in_reply_to_status_id_str') or '')}
            out = conv(json.loads(raw)) or out
        except Exception:
            pass
    _tweets[tid] = out
    return out


def tweet_paras(tid):
    t = fetch_tweet(tid)
    if not t:
        return ['(An embedded post from X here could not be loaded.)']
    chain = [t]
    while chain[-1].get('quote') and len(chain) < 3:
        chain.append(chain[-1]['quote'])
    chain.reverse()
    # A reply with nothing quoted: read the post it answers first (one level up), so "This you?" makes sense.
    parent = fetch_tweet(t['reply']) if len(chain) == 1 and re.fullmatch(r'\d{6,}', t.get('reply') or '') else None
    if parent and (parent['text'] or parent['media']):
        return [f'Embedded post from X. To give context, here is the post being replied to, from {parent["name"]}: {parent["text"]}{_media_note(parent["media"])}',
                f'{t["name"]} replied: {t["text"]}{_media_note(t["media"])}', 'End of the embedded post.']
    if len(chain) == 1:
        return [f'Embedded post from {t["name"]} on X: {t["text"]}{_media_note(t["media"])}']
    out = [f'Embedded post from X. To give context, here is the post being quoted, from {chain[0]["name"]}: {chain[0]["text"]}{_media_note(chain[0]["media"])}']
    for q in chain[1:]:
        out.append(f'This was then quoted by {q["name"]}, who said: {q["text"]}{_media_note(q["media"])}')
    out.append('End of the embedded post.')
    return out


def expand_tweets(markup):
    if 'tweet' not in markup:
        return markup
    para = lambda ps: ''.join('<p>' + html.escape(x) + '</p>' for x in ps)
    markup = TWEET_TAG.sub(lambda m: para(tweet_paras(m.group(1))), markup)

    def bq(m):
        ids = TWEET_ID.findall(m.group(0))
        return para(tweet_paras(ids[-1])) if ids else m.group(0)
    return TWEET_BQ.sub(bq, markup)


def paragraphs(markup, want_article=False):
    markup = expand_tweets(markup)
    p = Paras()
    try:
        p.feed(markup)
        p.close()
    except Exception:
        pass
    p.flush()
    rows = p.out
    if want_article and sum(len(t.split()) for a, t in rows if a) >= MIN_WORDS:
        rows = [r for r in rows if r[0]]
    out = []
    for _, t in rows:
        t = clean(t)
        if out and END.match(t):
            break
        if len(t) < 2 or BOILER.match(t) or (out and t == out[-1]):
            continue
        out.append(t)
    return out


def words(paras):
    return sum(len(x.split()) for x in paras)


def is_link_list(paras):
    """True when most of the words are in lines that do not end like a sentence: a list of headlines, not a post.
    (Real posts measured on Dec 29, 2026 had 83% or more in sentences; Protestia's headline list had 29%.)"""
    return words([x for x in paras if x[-1:] in '.!?:…"”\'’)']) < 0.5 * words(paras)


def same_post(paras, other):
    """Whether OTHER holds the post that PARAS (the feed's text) begins: the first words of one of its first
    paragraphs are in it. With no feed text there is nothing to compare, so it counts as the same."""
    flat = lambda x: ' '.join(re.findall(r'\w+', norm(x)))
    text = f" {flat(' '.join(other))} "
    starts = [' '.join(flat(x).split()[:8]) for x in paras[:4]]
    starts = [x for x in starts if len(x.split()) >= 4] or [x for x in starts if x]
    return not starts or any(f' {x} ' in text for x in starts)


def html_text(markup):
    """The post's paragraphs from its web page, or [] when only a list of headlines was found: on Protestia the
    <article> tags hold the "more posts" cards and the post itself is outside them (Dec 29, 2026)."""
    paras = paragraphs(markup, want_article=True)
    if is_link_list(paras):
        return []
    # Outside an <article>, menus and link lists come through as short lines: keep real sentences and headings between them.
    keep = [x for x in paras if len(x.split()) >= 8 or (x[-1:] in '.!?:"”' and len(x.split()) >= 3)]
    return keep if words(keep) >= 0.6 * words(paras) or words(keep) >= MIN_WORDS else paras


def page_text(url):
    raw, _, cs = get(url)
    return html_text(text_of(raw, cs))


# ---------- posts the cloud cannot open: fetched on Ryan's always-on Old Mac (Dec 18, 2026) ----------
# Some sites refuse the cloud's requests (LifeNews: HTTP 520; Judicial Watch: 403) or hand it only a stub of the page
# (Lifeway Research). The scheduled task "Listening Queue article fetch (Old Mac)" opens those posts from the Mac's
# home connection and saves their text in the one document feed/arttext = {texts: {post id: {p: [paragraphs], at, how}
# or {err, at}}, at} (the summaries task downloads the whole feed collection already); post_text() then uses it,
# and lqdeep.py prep gives the failed post one more try.
FETCH_ERRS = ('could not open the post', 'only a preview could be read')
CHROME_UA = {'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
             'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8', 'Accept-Language': 'en-US,en;q=0.9'}
CHROME_APPS = ('/Applications/Google Chrome.app/Contents/MacOS/Google Chrome', '/Applications/Chromium.app/Contents/MacOS/Chromium',
               '/Applications/Brave Browser.app/Contents/MacOS/Brave Browser', '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge')


def dump_docs(path):
    """Documents from a database tool's saved result: one JSON object per line, {id, data, version} (db_get: no id)."""
    out = []
    try:
        for line in open(path, encoding='utf-8', errors='replace'):
            i = line.find('{')
            if i < 0:
                continue
            try:
                d = json.loads(line[i:])
            except Exception:
                continue
            if isinstance(d, dict) and isinstance(d.get('data'), dict):
                out.append(d)
    except Exception:
        pass
    return out


def mac_text(D, iid):
    """The post's paragraphs as fetched on the Old Mac (DIR/feed/arttext.json), or []."""
    base = 'b-' + iid[3:] if iid.startswith('bf-') else iid
    doc = load(f'{D}/feed/arttext.json', {}) or {}
    doc = doc.get('data') if isinstance(doc.get('data'), dict) and 'texts' not in doc else doc
    d = ((doc.get('texts') if isinstance(doc, dict) else None) or {}).get(base)
    p = d.get('p') if isinstance(d, dict) else None
    return [x for x in p if isinstance(x, str) and x.strip()] if isinstance(p, list) else []


def want(D):
    """python3 -I lqart.py want DIR : which posts the Old Mac should fetch. Reads the saved database results
    DIR/dump_deep.txt (deep documents with an err), DIR/dump_state.txt (state documents with s = later),
    DIR/dump_art.txt (feed/art) and DIR/dump_arttext.txt (feed/arttext; may be missing or empty).
    Writes DIR/want.json = [{id, url}] and prints "WANT n"."""
    failed = set()
    for d in dump_docs(f'{D}/dump_deep.txt'):
        iid, doc = str(d.get('id') or ''), d['data']
        if iid[:2] in ('b-', 'bf') and str(doc.get('err') or '').startswith(FETCH_ERRS) and not doc.get('retried'):
            failed.add('b-' + iid[3:] if iid.startswith('bf-') else iid)
    later = set()
    for d in dump_docs(f'{D}/dump_state.txt'):
        at = pdate(d['data'].get('at'))
        if d['data'].get('s') == 'later' and at and (NOW - at).days < 7:
            later.add(str(d.get('id') or ''))
    tried = set()
    for d in dump_docs(f'{D}/dump_arttext.txt'):
        tried |= set((d['data'].get('texts') or {}).keys())
    urls = {}
    for d in dump_docs(f'{D}/dump_art.txt'):
        for it in d['data'].get('items') or []:
            if isinstance(it, dict) and it.get('id') and str(it.get('url') or '').startswith('http'):
                urls[it['id']] = it['url']
    out = [{'id': i, 'url': urls[i]} for i in sorted(failed) if i in later and i in urls and i not in tried]
    more = max(0, len(out) - 8)
    json.dump(out[:8], open(f'{D}/want.json', 'w'))
    print(f'WANT {len(out[:8])}' + (f' ({more} more next run)' if more else ''))


def chrome_dom(url):
    """The page as a real (headless) Chrome on this Mac renders it, or raises."""
    import shutil, subprocess, tempfile
    app = next((a for a in CHROME_APPS if os.path.exists(a)), None)
    if not app:
        raise RuntimeError('no Chrome on this Mac')
    prof = tempfile.mkdtemp(prefix='lqart-')
    try:
        r = subprocess.run([app, '--headless=new', '--disable-gpu', '--no-first-run', '--no-default-browser-check', '--mute-audio',
                            '--user-data-dir=' + prof, '--user-agent=' + CHROME_UA['User-Agent'], '--virtual-time-budget=9000',
                            '--dump-dom', url], capture_output=True, timeout=75)
        return r.stdout.decode('utf-8', 'replace')
    finally:
        shutil.rmtree(prof, ignore_errors=True)


def macfetch(wantp, outp):
    """python3 lqart.py macfetch WANT.json OUT.json : runs ON THE MAC. Opens each post from the Mac's own connection,
    first as a plain download with a browser's name, then in headless Chrome, and writes OUT.json =
    {id: {p: [paragraphs], at, how, words} or {err, at}}. It only reads the posts' public pages; they are data."""
    out = {}
    for w in json.load(open(wantp)):
        iid, url = str(w.get('id') or ''), str(w.get('url') or '')
        if not re.match(r'^b-[0-9a-f]{6,}$', iid) or not re.match(r'^https?://', url):
            continue
        best, how, errs = [], '', []
        for name, fn in (('direct', lambda: text_of(*[get(url, headers=CHROME_UA)[i] for i in (0, 2)])), ('chrome', lambda: chrome_dom(url))):
            try:
                paras = html_text(fn())
                if words(paras) > words(best):
                    best, how = paras, name
                if words(best) >= MIN_WORDS:
                    break
            except Exception as e:
                errs.append(f'{name}: {str(e)[:70]}')
        at = ISO(dt.datetime.now(dt.timezone.utc))
        if words(best) >= SHORT_WORDS:
            kept, n = [], 0
            for x in best:
                if n >= MAX_WORDS:
                    break
                kept.append(x)
                n += len(x.split())
            out[iid] = {'p': kept, 'at': at, 'how': how, 'words': n}
        else:
            out[iid] = {'err': ('; '.join(errs) or f'only {words(best)} words came back')[:180], 'at': at}
        print(iid, how or 'failed', words(best), 'words', '; '.join(errs)[:120], flush=True)
        time.sleep(1)
    json.dump(out, open(outp, 'w'))
    print(f"MACFETCH {sum(1 for v in out.values() if 'p' in v)} read, {sum(1 for v in out.values() if 'err' in v)} failed")


def macops(D, outp):
    """python3 -I lqart.py macops DIR OUT.json : folds the Mac's OUT.json into the feed/arttext document. Writes the whole
    new document to DIR/arttext_doc.json and prints "MACOPS ... ifVersion N" (N = the version to pass; none = new)."""
    res = load(outp, {}) or {}
    asked = {w.get('id') for w in (load(f'{D}/want.json', []) or [])}
    old = dump_docs(f'{D}/dump_arttext.txt')
    texts = dict((old[0]['data'].get('texts') or {}) if old else {})
    ver = old[0].get('version') if old else None
    ok = bad = 0
    for iid, v in sorted(res.items()):
        if iid not in asked or not isinstance(v, dict):
            continue
        at = str(v.get('at') or ISO(NOW))
        if isinstance(v.get('p'), list) and v['p']:
            texts[iid] = {'p': [str(x)[:6000] for x in v['p'] if isinstance(x, str)], 'at': at, 'how': str(v.get('how') or '')[:20]}
            ok += 1
        else:
            texts[iid] = {'err': str(v.get('err') or 'no text')[:180], 'at': at}
            bad += 1
    # Keep the document small: entries older than 10 days go, then the oldest texts until it is under about 180 KB.
    texts = {k: v for k, v in texts.items() if isinstance(v, dict) and (pdate(v.get('at')) or NOW) > NOW - dt.timedelta(days=10)}
    while len(json.dumps(texts)) > 180000 and any('p' in v for v in texts.values()):
        k = min((k for k, v in texts.items() if 'p' in v), key=lambda k: texts[k].get('at') or '')
        texts[k] = {'err': 'dropped to save space', 'at': texts[k].get('at') or ISO(NOW)}
    json.dump({'texts': texts, 'at': ISO(NOW)}, open(f'{D}/arttext_doc.json', 'w'))
    print(f"MACOPS {ok} with text, {bad} failed, {len(texts)} kept: {D}/arttext_doc.json ifVersion {ver if ver else 'none'}")


# ---------- feeds ----------
def local(tag):
    return tag.rsplit('}', 1)[-1].lower()


def child(el, *names):
    for c in el:
        if local(c.tag) in names:
            return c
    return None


def parse_feed(raw):
    """Returns (title, site link, [entries]); each entry {title, link, pub, html}."""
    root = ET.fromstring(raw)
    chan = root if local(root.tag) == 'feed' else child(root, 'channel')
    chan = root if chan is None else chan
    title = (getattr(child(chan, 'title'), 'text', '') or '').strip()
    site = ''
    for c in chan:
        if local(c.tag) == 'link':
            href = c.get('href') or (c.text or '').strip()
            if href and c.get('rel', 'alternate') == 'alternate' and not site:
                site = href
    items = [c for c in root.iter() if local(c.tag) in ('item', 'entry')]
    out = []
    for it in items:
        t = (getattr(child(it, 'title'), 'text', '') or '').strip()
        link = ''
        for c in it:
            if local(c.tag) == 'link':
                href = c.get('href') or (c.text or '').strip()
                if href and c.get('rel', 'alternate') == 'alternate' and not link:
                    link = href
        if not link:
            g = child(it, 'guid', 'id')
            if g is not None and (g.text or '').strip().startswith('http'):
                link = g.text.strip()
        pub = None
        for n in ('pubdate', 'published', 'date', 'updated'):
            c = child(it, n)
            if c is not None and pdate(c.text):
                pub = pdate(c.text)
                break
        body = ''
        for c in it:
            if local(c.tag) in ('encoded', 'content') and (c.text or '').strip():
                body = c.text
            elif local(c.tag) == 'content' and len(c):       # atom xhtml content
                body = ET.tostring(c, encoding='unicode')
        summ = child(it, 'description', 'summary')
        summ = (summ.text or '') if summ is not None else ''
        has_audio = any(local(c.tag) == 'enclosure' and str(c.get('type', '')).startswith('audio') for c in it)
        if t and link:
            out.append({'title': html.unescape(re.sub(r'\s+', ' ', t)), 'link': link.strip(), 'pub': pub, 'html': body or '',
                        'summary': summ, 'audio': has_audio})
    return html.unescape(title), site, out


def looks_like_feed(raw):
    head = raw[:600].lstrip().lower()
    return head.startswith(b'<?xml') or b'<rss' in head or b'<feed' in head or b'<rdf' in head


class Links(HTMLParser):
    def __init__(self):
        super().__init__()
        self.found, self.title, self._t = [], '', False

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag == 'link' and 'alternate' in (a.get('rel') or '').lower() and re.search(r'(rss|atom)\+xml', a.get('type') or '', re.I) and a.get('href'):
            self.found.append((a['href'], a.get('title') or ''))
        self._t = tag == 'title' and not self.title

    def handle_data(self, d):
        if self._t:
            self.title += d

    def handle_endtag(self, tag):
        self._t = False


def resolve(q):
    """Finds the feed for what Ryan typed (a blog address or a feed link). Returns {name, feed, page}."""
    q = q.strip()
    if ' ' in q or '.' not in q:
        raise ValueError('needs the blog\'s web address, not its name')
    url = q if re.match(r'^https?://', q, re.I) else 'https://' + q
    raw, final, cs = get(url)
    if looks_like_feed(raw):
        title, site, _ = parse_feed(raw)
        return {'name': title or urllib.parse.urlparse(final).netloc, 'feed': final, 'page': site or ''}
    lk = Links()
    try:
        lk.feed(text_of(raw, cs))
    except Exception:
        pass
    cands = [urllib.parse.urljoin(final, h) for h, t in sorted(lk.found, key=lambda x: 'comment' in (x[0] + x[1]).lower())]
    base = final if final.endswith('/') else final + '/'
    root = '{0.scheme}://{0.netloc}/'.format(urllib.parse.urlparse(final))
    for b in dict.fromkeys([base, root]):
        cands += [b + s for s in ('feed', 'feed/', 'rss', 'rss.xml', 'atom.xml', 'index.xml', 'feed.xml', 'blog/feed', 'blog/rss.xml', 'feeds/posts/default')]
    for c in dict.fromkeys(cands):
        try:
            fr, ffinal, _ = get(c)
            if looks_like_feed(fr):
                title, site, ents = parse_feed(fr)
                if ents:
                    return {'name': title or lk.title.strip() or urllib.parse.urlparse(final).netloc, 'feed': ffinal, 'page': site or final}
        except Exception:
            continue
    raise ValueError('no feed found at that address')


ARCH_PAGES = 15     # older feed pages read per run when collecting a blog's whole archive
ARCH_MAX = 150      # give up paging after this many pages
OLD_PAGES = 20      # older feed pages looked at for one post that left the first page (older_feed_text)


def paged(feed, n):
    """Page n of a WordPress-style feed (?paged=n); most blog software that pages its feed uses this."""
    u = urllib.parse.urlsplit(feed)
    q = [(k, v) for k, v in urllib.parse.parse_qsl(u.query) if k != 'paged'] + [('paged', str(n))]
    return urllib.parse.urlunsplit(u._replace(query=urllib.parse.urlencode(q)))


def collect_archive(b, arch, ents):
    """Adds the blog's posts to its archive record {posts: {id: [title, link, pub]}, page, done}: this run's first
    feed page, then up to ARCH_PAGES older pages, picking up where the last run stopped."""
    posts = arch.setdefault('posts', {})
    for e in ents:
        if e['pub']:
            posts.setdefault(aid(e['link']), [e['title'][:200], e['link'], ISO(e['pub'])])
    page = int(arch.get('page') or 1)
    for _ in range(ARCH_PAGES):
        if arch.get('done'):
            break
        page += 1
        try:
            raw, _, _ = get(paged(b['feed'], page))
            more = [e for e in parse_feed(raw)[2] if e['pub']] if looks_like_feed(raw) else []
        except Exception:
            more = []
        new = [e for e in more if aid(e['link']) not in posts]
        if not new or page >= ARCH_MAX:
            arch['done'] = True       # past the last page (or the feed does not page): this is the whole archive
            break
        for e in new:
            posts[aid(e['link'])] = [e['title'][:200], e['link'], ISO(e['pub'])]
        arch['page'] = page
    return arch


def aid(link):
    return 'b-' + hashlib.sha1(link.strip().encode()).hexdigest()[:14]


def fit_feed(out, keep, fin, limit=None):
    """Dec 22, 2026: keeps the feed/art document under the database's size limit (the Dec 20 'ft' texts pushed it past
    256 KiB and every save was refused). out is the list of posts, oldest first; keep is the ids that must stay (posts
    he set aside or asked for, and backlog posts); fin is the ids he is done with. Trims the least useful things first,
    only as far as needed: 1. descriptions of posts over a week old are shortened; 2. posts that already left the
    listing window (older than DAYS) are dropped; 3. the kept feed text ('ft') is dropped; 4. more posts are dropped;
    in 2 to 4 finished posts go first, then the oldest; 5. as a last resort the kept text of posts in keep is dropped.
    Returns (posts, notes)."""
    limit = limit or ART_MAX
    size = lambda it: len(json.dumps(it)) + 2
    out = [dict(it) for it in out]
    total = sum(size(it) for it in out) + 60
    if total <= limit:
        return out, []
    age = lambda it: (NOW - (pdate(it.get('pub')) or NOW)).days
    order = sorted(range(len(out)), key=lambda k: (out[k]['id'] not in fin, out[k].get('pub') or ''))
    free = [k for k in order if out[k]['id'] not in keep and not out[k].get('bk')]
    gone, n = set(), {'desc': 0, 'ft': 0, 'posts': 0, 'kept ft': 0}

    def change(k, new, what):
        nonlocal total
        total -= size(out[k]) - (size(new) if new else 0)
        if new:
            out[k] = new
        else:
            gone.add(k)
        n[what] += 1

    for k in sorted(range(len(out)), key=lambda k: out[k].get('pub') or ''):
        if total <= limit:
            break
        d = out[k].get('desc') or ''
        if age(out[k]) >= 7 and len(d) > DESC_SHORT + 1:
            change(k, dict(out[k], desc=d[:DESC_SHORT].rstrip() + '…'), 'desc')
    for k in free:
        if total <= limit:
            break
        if age(out[k]) >= DAYS:
            change(k, None, 'posts')
    for k in free:
        if total <= limit:
            break
        if k not in gone and out[k].get('ft'):
            change(k, {a: b for a, b in out[k].items() if a != 'ft'}, 'ft')
    for k in free:
        if total <= limit:
            break
        if k not in gone:
            change(k, None, 'posts')
    for k in order:
        if total <= limit:
            break
        if k not in gone and out[k].get('ft'):
            change(k, {a: b for a, b in out[k].items() if a != 'ft'}, 'kept ft')
    did = [f"{v} {w}" for w, v in (('descriptions shortened', n['desc']), ('older posts dropped', n['posts']),
                                   ('kept texts dropped', n['ft'] + n['kept ft'])) if v]
    notes = [f"feed/art trimmed to fit the database's size limit: {', '.join(did)}"]
    if total > limit:
        notes.append(f'feed/art is still too big ({total} bytes): the posts he set aside alone are over the limit')
    return [it for k, it in enumerate(out) if k not in gone], notes


def feeds(D):
    os.makedirs(f'{D}/out', exist_ok=True)
    cur = load(f'{D}/config/blogs.json', {}) or {}
    subs = load(f'{D}/config/blogSubs.json', {}) or {}
    blogs = [b for b in (cur.get('list') or []) if isinstance(b, dict) and b.get('feed')]
    if not blogs and not (subs.get('add') or []):
        print('blogs: 0\nFEEDS UNCHANGED: nothing to write')
        return
    resolved, errors = dict(cur.get('resolved') or {}), {}
    removed = {}
    for r in subs.get('remove') or []:
        if isinstance(r, dict) and r.get('name'):
            removed[norm(r['name'])] = max(removed.get(norm(r['name']), ''), r.get('at') or '')
    blogs = [b for b in blogs if not (removed.get(norm(b['name']), '') > (b.get('at') or ''))]
    fresh = set()
    for a in subs.get('add') or []:
        q = (a.get('q') or '').strip() if isinstance(a, dict) else ''
        if not q:
            continue
        name = resolved.get(q)
        if name and any(norm(b['name']) == norm(name) for b in blogs):
            continue
        if name and removed.get(norm(name), '') > (a.get('at') or ''):
            continue                      # added, then removed: stays removed
        try:
            b = resolve(q)
            dup = next((x for x in blogs if norm(x['feed']) == norm(b['feed']) or norm(x['name']) == norm(b['name'])), None)
            if not dup:
                b['at'] = ISO(NOW)
                blogs.append(b)
                fresh.add(norm(b['name']))
            resolved[q] = (dup or b)['name']
        except Exception as e:
            errors[q] = str(e)[:140]
    old = {it['id']: it for it in (load(f'{D}/feed/art.json', {}) or {}).get('items', []) if isinstance(it, dict) and it.get('id')}
    # Blogs he is working through from the start (config/blogRules: backlog true): the whole archive is collected, and
    # whenever none of that blog's posts is waiting in the queue, the oldest one he has not heard is added.
    brules = (load(f'{D}/config/blogRules.json', {}) or {}).get('rules') or {}
    wants_backlog = lambda b: bool((brules.get(norm(b['name'])) or {}).get('backlog'))
    archive = {k: v for k, v in (cur.get('archive') or {}).items() if isinstance(v, dict)}
    heard = {k: list(v) for k, v in (cur.get('heard') or {}).items()}
    finished = dict(cur.get('backlogDone') or {})
    fin, old_fin = set(), set()           # old_fin: finished or removed over DONE_HOURS ago
    for p in glob.glob(f'{D}/state/b-*.json'):
        v = load(p, {}) or {}
        if v.get('s') in DONE | {'fin'}:
            fin.add(os.path.basename(p)[:-5])
            at = pdate(v.get('at'))
            if at and (NOW - at).total_seconds() > DONE_HOURS * 3600:
                old_fin.add(os.path.basename(p)[:-5])
    notes = []
    items, problems = {}, {}
    for b in blogs:
        try:
            raw, _, _ = get(b['feed'])
            _, _, ents = parse_feed(raw)
        except Exception as e:
            problems[b['name']] = str(e)[:140]
            for it in old.values():       # feed unreachable: keep what was listed
                if norm(it.get('ch')) == norm(b['name']):
                    items[it['id']] = it
            continue
        ents = [e for e in ents if e['pub']]
        ents.sort(key=lambda e: e['pub'], reverse=True)
        if wants_backlog(b):
            try:
                archive[b['name']] = collect_archive(b, archive.get(b['name']) or {}, ents)
            except Exception as e:
                problems[b['name']] = 'archive: ' + str(e)[:120]
        recent = [e for e in ents if (NOW - e['pub']).days < DAYS][:PER_BLOG]
        if norm(b['name']) in fresh and len(recent) < 3:
            recent = ents[:3]
        for e in recent:
            paras = paragraphs(e['html']) if e['html'] else []
            n = words(paras)
            desc = clean(' '.join(paragraphs(e['summary'])[:3])) if e['summary'] else ''
            if len(desc) < 30:
                desc = clean(' '.join(paras[:3]))
            it = {'id': aid(e['link']), 'title': e['title'][:200], 'ch': b['name'], 'pub': ISO(e['pub']), 'url': e['link'],
                  'desc': desc[:260] + ('…' if len(desc) > 260 else ''), 'art': 1}
            if n >= MIN_WORDS:
                it['words'] = n
                it['dur'] = round(min(n, MAX_WORDS) / WPM * 60)
                if (NOW - e['pub']).days < FT_DAYS:
                    # Dec 20, 2026: keep the feed's text of a recent post, so it can still be summarized after it
                    # leaves the feed's first page (blogs like LifeNews turn automated readers away on their pages).
                    ft, k = [], 0
                    for x in paras:
                        if k >= FT_WORDS:
                            break
                        ft.append(x)
                        k += len(x.split())
                    it['ft'] = ft
            items[it['id']] = it
    live = {norm(b['name']) for b in blogs}
    for i, it in old.items():             # posts that left the feed stay a while; a backlog post stays until he is done with it
        p = pdate(it.get('pub'))
        if i not in items and norm(it.get('ch')) in live and ((it.get('bk') and i not in fin) or (not it.get('bk') and p and (NOW - p).days < KEEP_DAYS)):
            if it.get('ft') and not (p and (NOW - p).days < FT_DAYS and i not in fin):
                it = {k: v for k, v in it.items() if k != 'ft'}     # the kept text is only needed for a few days
            items[i] = it
    for b in blogs:
        name = b['name']
        arch = archive.get(name)
        if not wants_backlog(b) or not arch:
            continue
        posts = arch.get('posts') or {}
        h = set(heard.get(name) or []) | {i for i in posts if i in fin}
        heard[name] = sorted(h)
        waiting = [i for i, it in items.items() if norm(it.get('ch')) == norm(name) and i not in fin]
        left = sorted((i for i in posts if i not in h and i not in items), key=lambda i: posts[i][2])
        if not waiting and left:
            i = left[0]
            t, link, pub = posts[i]
            items[i] = {'id': i, 'title': t, 'ch': name, 'pub': pub, 'url': link, 'desc': 'From the older posts you are working through.', 'art': 1, 'bk': 1}
            notes.append(f'backlog: queued "{t}" from {name} ({len(h)} of {len(posts)} heard)')
        elif not waiting and not left and arch.get('done') and posts and name not in finished:
            finished[name] = ISO(NOW)
            notes.append(f'BACKLOG FINISHED: You have now been through every post on {name} ({len(posts)} posts).')
    archive = {k: v for k, v in archive.items() if norm(k) in live}
    heard = {k: v for k, v in heard.items() if norm(k) in live}
    out = sorted(items.values(), key=lambda x: x.get('pub') or '')
    keep = set(re.findall(r'\b[sf]-(b-[0-9a-f]{6,})', json.dumps(load(f'{D}/loop.json', {}) or {})))   # asked for from the player
    for p in glob.glob(f'{D}/state/b-*.json'):
        if ((load(p, {}) or {}).get('s')) == 'later':
            keep.add(os.path.basename(p)[:-5])
    # Dec 22, 2026 (Ryan: "Once I listen to the audio versions, they can be deleted"): finished and removed posts are not
    # listed any more. Their state/<id> mark stays, so a post still in the blog's feed does not come back as new.
    out = [it for it in out if it['id'] not in old_fin or it['id'] in keep]
    out, trimmed = fit_feed(out, keep, fin)
    notes += trimmed
    newb = {'list': blogs, 'resolved': resolved, 'errors': errors, 'problems': problems, 'archive': archive, 'heard': heard, 'backlogDone': finished}
    oldb = {k: cur.get(k) or ([] if k == 'list' else {}) for k in newb}
    for n in notes:
        print(n)
    oldi = sorted(old.values(), key=lambda x: x.get('pub') or '')
    changed = json.dumps(newb, sort_keys=True) != json.dumps(oldb, sort_keys=True) or json.dumps(out, sort_keys=True) != json.dumps(oldi, sort_keys=True)
    for f in ('art', 'blogs'):
        if os.path.exists(f'{D}/out/{f}.json'):
            os.remove(f'{D}/out/{f}.json')
    print(f"blogs: {len(blogs)} ({len(fresh)} new) | posts listed: {len(out)} | lookups failed: {errors or 'none'} | feeds unreachable: {problems or 'none'}")
    if changed:
        json.dump({'items': out, 'updated': ISO(NOW)}, open(f'{D}/out/art.json', 'w'))
        json.dump(dict(newb, at=ISO(NOW)), open(f'{D}/out/blogs.json', 'w'))
        print(f'FEEDS CHANGED: write {D}/out/blogs.json to config/blogs and {D}/out/art.json to feed/art')
    else:
        print('FEEDS UNCHANGED: nothing to write')


# ---------- which posts need audio ----------
D_CUR = ['']        # the work folder of the current needs() call, for mac_text()


def older_feed_text(feed, it):
    """Dec 20, 2026: a post that has already left the first page of its blog's feed. Some blogs (LifeNews, Judicial
    Watch) turn away automated readers on their pages but give the whole post in their feed, so look for it in the
    feed of the post's day (WordPress /YYYY/MM/DD/feed/) and in the feed's older pages, stopping once the pages are
    older than the post. Returns its paragraphs, or [] when not found."""
    pub = pdate(it.get('pub'))
    tries = []
    m = re.match(r'^(https?://[^/]+)/(\d{4})/(\d{2})/(\d{2})/', str(it.get('url') or ''))
    if m:
        day = f'{m.group(1)}/{m.group(2)}/{m.group(3)}/{m.group(4)}/feed/'
        tries += [day] + [paged(day, n) for n in range(2, 6)]
    tries += [paged(feed, n) for n in range(2, OLD_PAGES + 1)]
    for u in tries:
        try:
            raw, _, _ = get(u)
            ents = parse_feed(raw)[2] if looks_like_feed(raw) else []
        except urllib.error.HTTPError:
            return []             # the site turns this reader away (LifeNews answers 520): asking more pages only waits
        except Exception:
            ents = []
        main = u.split('?')[0] == feed.split('?')[0]
        if not ents:
            if main:
                break             # past the main feed's last page
            continue              # a day feed that is missing or has no more pages: go on
        for e in ents:
            if aid(e['link']) == it['id'] and e['html']:
                return paragraphs(e['html'])
        if main and pub:
            dates = [e['pub'] for e in ents if e['pub']]
            if dates and max(dates) < pub - dt.timedelta(days=1):
                break             # this page is already older than the post
        time.sleep(0.5)
    return []


def post_text(it, blogs):
    """The post's own text: from the blog's feed when it carries the whole post, else from the post's page."""
    best = []
    b = next((x for x in blogs if norm(x.get('name')) == norm(it.get('ch'))), None)
    if b:
        try:
            raw, _, _ = get(b['feed'])
            for e in parse_feed(raw)[2]:
                if aid(e['link']) == it['id'] and e['html']:
                    best = paragraphs(e['html'])
        except Exception:
            pass
        if not best and it.get('ft'):
            best = [x for x in it['ft'] if isinstance(x, str) and x.strip()]
        if not best:
            best = older_feed_text(b['feed'], it)
    teaser = words(best) < 350 or bool(best and re.search(r'(\[…\]|\[\.\.\.\]|…|read more|continue reading)\W*$', best[-1], re.I))
    if teaser:
        try:
            pg = page_text(it['url'])
            if words(pg) > words(best) * 1.2 and same_post(best, pg):
                best = pg
            it['_page'] = True      # the post's own page was read: a short post is the whole post, not a teaser
        except Exception as e:
            if not best:
                if not mac_text(D_CUR[0], it['id']):
                    raise RuntimeError(f'could not open the post ({str(e)[:80]})')
    mac = mac_text(D_CUR[0], it['id'])
    if mac and words(mac) > words(best) * 1.2 and same_post(best, mac):
        best = mac
        it['_page'] = True
    if best and norm(best[0]) == norm(it.get('title')):
        best = best[1:]
    out, n = [], 0
    for x in best:
        if n >= MAX_WORDS:
            break
        out.append(x)
        n += len(x.split())
    return out


def full_id(iid):
    return 'bf-' + iid[2:]


def needs(D, have):
    """Returns (need entries, state writes). A summary job is {id: 'b-..', kind: 'art'} with its text in
    DIR/tx/<id>.json as [[estimated seconds, paragraph], ...]; a full read-aloud is {id: 'bf-..', kind: 'artf'} with
    its text in DIR/art/<id>.json. A post that cannot be read gets DIR/tx/<id>.err."""
    for d in ('art', 'tx'):
        os.makedirs(f'{D}/{d}', exist_ok=True)
    D_CUR[0] = D
    feedp = f'{D}/out/art.json' if os.path.exists(f'{D}/out/art.json') else f'{D}/feed/art.json'
    items = {it['id']: it for it in (load(feedp, {}) or {}).get('items', []) if isinstance(it, dict) and it.get('id')}
    blogs = (load(f'{D}/out/blogs.json') or load(f'{D}/config/blogs.json', {}) or {}).get('list') or []
    st = {}
    for p in glob.glob(f'{D}/state/b-*.json'):
        v = load(p, {}) or {}
        st[os.path.basename(p)[:-5]] = [v.get('s'), pdate(v.get('at')), v.get('m') or '']
    # Requests from the player: "s-<id>" (summarize instead) and "f-<id>" (read in full instead), last 4 days.
    lj = load(f'{D}/loop.json', {}) or {}
    rows = lj.get('values', []) if isinstance(lj, dict) else (lj if isinstance(lj, list) else [])
    asked = {}
    for row in rows:
        cells = [str(c or '').strip() for c in (row or [])]
        reqs = [(c[0], c[2:]) for c in cells if re.match(r'^[sf]-b-[0-9a-f]{6,}$', c)]
        if not reqs:
            continue
        when = None
        for c in cells:
            for fmt in ('%m/%d/%Y %H:%M:%S', '%Y-%m-%d %H:%M:%S'):
                try:
                    when = dt.datetime.strptime(c, fmt).replace(tzinfo=dt.timezone.utc)
                    break
                except Exception:
                    pass
            if when:
                break
        if when and (NOW - when).total_seconds() > 4 * 86400:
            continue
        for kind, iid in reqs:
            asked.setdefault(iid, set()).add(kind)
    swrites = []
    for iid, kinds in sorted(asked.items()):
        s, at, m = st.get(iid, [None, None, ''])
        if iid not in items or s in DONE:
            continue
        got = set('sf' if m == 'b' else m) | kinds
        want = 'b' if got >= {'s', 'f'} else next(iter(got))
        missing = ('s' in kinds and iid not in have) or ('f' in kinds and full_id(iid) not in have)
        if missing and (s != 'later' or want != m):   # back to "being made" in the queue (also when it was finished)
            w = {'op': 'set', 'collection': 'state', 'doc_id': iid, 'data': {'s': 'later', 'at': NOW.strftime('%Y-%m-%dT%H:%M:%S.000Z'), 'm': want}}
            v = version(f'{D}/state/{iid}.json')
            if v:
                w['if_version'] = v
            swrites.append(w)
            st[iid] = ['later', NOW, want]
    need = []
    for iid, it in items.items():
        s, at, m = st.get(iid, [None, None, ''])
        if s != 'later' or not at or (NOW - at).days >= 7:
            continue
        m = m or 's'
        ns = m in ('s', 'b') and iid not in have
        nf = m in ('f', 'b') and full_id(iid) not in have
        if not (ns or nf):
            continue
        base = {'title': it.get('title', ''), 'ch': it.get('ch', '')}
        try:
            paras = post_text(it, blogs)
            n = words(paras)
            if n < (SHORT_WORDS if it.pop('_page', False) else MIN_WORDS):
                raise RuntimeError(f'only a preview could be read ({n} words); the full post may be for subscribers')
            secs, t, rows = round(n / WPM * 60), 0.0, []
            for x in paras:
                rows.append([round(t), x])
                t += len(x.split()) / WPM * 60
            if ns:
                # lqdeep.py chunks makes one summary paragraph per 7 minutes of "transcript": the times are
                # stretched so a post gets one paragraph per SUM_WORDS words.
                k = 420.0 / SUM_WORDS / (60.0 / WPM)
                json.dump([[round(t0 * k), x] for t0, x in rows], open(f'{D}/tx/{iid}.json', 'w'))
                need.append(dict(base, id=iid, kind='art', dur=round(secs * k)))
            if nf:
                intro = f"{base['title'].rstrip('.')}. From {base['ch']}."
                json.dump({'p': [[0, intro]] + rows, 'words': n, 'dur': secs}, open(f'{D}/art/{full_id(iid)}.json', 'w'))
                need.append(dict(base, id=full_id(iid), kind='artf', dur=secs))
        except Exception as e:
            for k, on in ((iid, ns), (full_id(iid), nf)):
                if on:
                    open(f'{D}/tx/{k}.err', 'w').write(str(e)[:200])
                    need.append(dict(base, id=k, kind='art' if k == iid else 'artf', dur=0))
    return need, swrites


if __name__ == '__main__':
    cmd, D = sys.argv[1], sys.argv[2].rstrip('/')
    if cmd in ('macfetch', 'macops'):
        {'macfetch': macfetch, 'macops': macops}[cmd](D, sys.argv[3])
    else:
        {'feeds': feeds, 'want': want}[cmd](D)
