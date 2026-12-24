"""Listening Queue read-aloud summaries: the mechanical half of the overnight run.

The scheduled run downloads the queue's database into DIR (ArtifactData out_dir dumps: DIR/feed/*.json,
DIR/config/deep.json, DIR/state/*.json, DIR/deep/*.json), then:

  python3 -I lqdeep.py prep DIR
      Picks the items to summarize: every item set aside with Audio summary (state later, last 2 days), plus items from a source switched on in config/deep, still in the queue
      (not removed or finished), no deep/<id> document yet, released within the last 7 days.
      Writes DIR/need.json and DIR/tx_start.js (YouTube ids, for the browser step); prints a summary.
  python3 -I lqdeep.py audio DIR          (run in the background; it can take a while)
      Installs faster-whisper on first use, downloads each podcast episode and transcribes it.
      Writes DIR/tx/<id>.json = [[startSecs, text], ...] or DIR/tx/<id>.err. Progress in DIR/audio.log;
      DIR/audio.done appears when finished.
  python3 -I lqdeep.py yt DIR RESULT_FILE
      Turns the saved browser result (window.__txres between @@BEGIN and @@END) into DIR/tx/<id>.json.
  python3 -I lqdeep.py chunks DIR
      Splits every transcript into parts of about 7 minutes (one paragraph each) and writes
      DIR/chunks/<id>.txt for the summarizer, plus DIR/jobs.json listing them.
  python3 -I lqdeep.py finalize DIR
      Reads DIR/sum/<id>.json (a JSON array of paragraph strings, one per part) and prints the
      ArtifactData batch files to send: DIR/batch_<n>.json. Items whose transcript failed get {err}.

Segmented shows (DIR/config/seg.json: podcasts switched to "Segments on" in the queue's Auto-sort tab): prep also
picks their new episodes (last 2 days). chunks writes those transcripts one line per few seconds with its time, and
the summarizer returns {"segments": [{start, end, title, paragraphs}]}: the stretches of the show between ad
breaks, each with its own summary.  python3 -I lqdeep.py segcheck DIR ID  says whether that answer is usable.
finalize stores them as deep/<id> = {p: [[startSecs, text], ...], sg: [[startSecs, endSecs, firstParagraph, title], ...]}
so the player can switch between the original and the summary segment by segment.

Lining up (Nov 26 2026): hosts that insert ads (Megaphone: Daily Wire shows) hand out a different file on every
download, with ad breaks of other lengths, so times measured on the copy transcribed here do not fit the copy the
player gets. The show's own audio is the same bytes in every copy. audio therefore keeps DIR/tx/<id>.fp (a few bytes
of the file at every second) for segmented episodes, and finalize stores, per segment, fingerprints taken just after
its start: deep/<id>.fp = {n: file size, b: bytes per second, k: [[[byte offset, hex], ...] per segment]}.
publish copies fp into a/<id>.json; the player finds those bytes in its own copy and shifts the segment times.

Whole-episode map (Dec 17 2026, Ryan: ads still played in sectioned episodes): the copy transcribed here and the copy
the phone gets have different ads in different places (the same download address handed out three different files in
ten minutes), so an ad the phone got in a slot that was empty here sat in the middle of a segment and was played, and
the ads after the sign-off always were. fp.d is therefore a fingerprint for about every second of the WHOLE measured
copy (see fp_table). The player finds them in its own copy: stretches that match are the show (the same bytes in every
copy) and anything in between was put in by the host, so it is skipped wherever it lies. Ads the host reads himself
are the same bytes in every copy; those still come from the summarizer's segment ends (ce), which now also cut the
ads and membership plugs after the last segment's content (see ad_cuts).
"""
import base64, datetime as dt, glob, json, os, re, subprocess, sys, time, urllib.request

NOW = dt.datetime.now(dt.timezone.utc)
ISO = lambda d: d.strftime('%Y-%m-%dT%H:%M:%SZ')
PART = 420          # seconds of episode per summary paragraph (7 minutes; between the 5 and 10 asked for)
MAXDAYS = 7
SEGDAYS = 2        # segmented shows: only episodes released in the last 2 days are picked automatically
MINSEG = 20        # a segment shorter than this many seconds is dropped
SHORT = 300        # 5 minutes or less: one short paragraph of about three sentences
DONE = {'done', 'fin', 'listened', 'removed'}


def load(path, default=None):
    try:
        d = json.load(open(path))
        return d.get('data', d) if isinstance(d, dict) and set(d) >= {'data'} and len(d) <= 3 else d
    except Exception:
        return default


def norm(s):
    return str(s or '').strip().lower()


def pdate(s):
    try:
        return dt.datetime.fromisoformat(str(s).replace('Z', '+00:00'))
    except Exception:
        return None


WAITING = ('not yet released', 'still streaming')   # a premiere or live stream: summarized once it has aired
MONTHS = {m: i + 1 for i, m in enumerate('jan feb mar apr may jun jul aug sep oct nov dec'.split())}


def recheck_at(err, at):
    """When a video that was not out yet is worth another look: its announced release time plus 3 hours
    (time for it to finish airing), and never sooner than 6 hours after the last look."""
    err, due = str(err or ''), None
    if err.startswith('still streaming'):
        due = at
    m = re.search(r'in (\d+) (minute|hour|day)', err)
    if m:
        due = at + dt.timedelta(**{m.group(2) + 's': int(m.group(1))})
    m = re.search(r'on ([A-Za-z]{3})[a-z]* (\d{1,2})', err)
    if not due and m and m.group(1).lower() in MONTHS:
        try:
            due = dt.datetime(at.year, MONTHS[m.group(1).lower()], int(m.group(2)), 12, tzinfo=dt.timezone.utc)
            if (at - due).days > 180:
                due = due.replace(year=at.year + 1)
        except ValueError:
            due = None
    due = (due or at + dt.timedelta(days=1)) + dt.timedelta(hours=3)
    return max(due, at + dt.timedelta(hours=6))


def log(D, msg):
    with open(f'{D}/audio.log', 'a') as f:
        f.write(time.strftime('%H:%M:%S ') + msg + '\n')


def prep(D):
    keys = (load(f'{D}/config/deep.json', {}) or {}).get('keys', {}) or {}
    on = set(keys)
    segkeys = (load(f'{D}/config/seg.json', {}) or {}).get('keys', {}) or {}
    segon = {k for k, v in segkeys.items() if isinstance(v, dict) and v.get('on')}
    have, retry = set(), {}
    for p in glob.glob(f'{D}/deep/*.json'):
        iid = os.path.basename(p)[:-5]
        raw = load(p, {}) or {}
        doc = raw if isinstance(raw, dict) else {}
        at = pdate(doc.get('at'))
        # A video YouTube had no transcript for gets one more try a day later (captions for long streams appear late).
        if (iid.startswith('y-') and doc.get('err') == 'no transcript available' and not doc.get('retried')
                and at and (NOW - at).total_seconds() >= 20 * 3600):
            rv = json.load(open(p)) if os.path.exists(p) else {}
            retry[iid] = (rv.get('version') if isinstance(rv, dict) else None) or 1   # err docs are written once
            continue
        # A premiere or live stream that had not aired yet is looked at again after its release time, as often as it
        # takes (each look rewrites the document, so its version is read fresh every run).
        if iid.startswith('y-') and str(doc.get('err') or '').startswith(WAITING) and at and NOW >= recheck_at(doc.get('err'), at):
            rv = json.load(open(p)) if os.path.exists(p) else {}
            retry[iid] = (rv.get('version') if isinstance(rv, dict) else None) or 1
            continue
        # A blog post the cloud could not open gets one more try once the Old Mac has fetched its text (feed/arttext).
        if (iid[:2] in ('b-', 'bf') and str(doc.get('err') or '').startswith(('could not open the post', 'only a preview could be read'))
                and not doc.get('retried')):
            ad = load(f'{D}/feed/arttext.json', {}) or {}
            ad = ad.get('data') if isinstance(ad.get('data'), dict) and 'texts' not in ad else ad
            mt = ((ad.get('texts') if isinstance(ad, dict) else None) or {}).get('b-' + iid[3:] if iid.startswith('bf-') else iid)
            # Dec 20, 2026: or once when the blog's feed carried the whole post (feed/art "words"): lqart.py now
            # looks for it in the feed's older pages, since these blogs turn away automated readers on their pages.
            fa = load(f'{D}/feed/art.json', {}) or {}
            fa = fa.get('data') if isinstance(fa.get('data'), dict) and 'items' not in fa else fa
            bid = 'b-' + iid[3:] if iid.startswith('bf-') else iid
            fw = next((x.get('words') for x in ((fa.get('items') if isinstance(fa, dict) else None) or [])
                       if isinstance(x, dict) and x.get('id') == bid), 0)
            if (isinstance(mt, dict) and mt.get('p')) or (isinstance(fw, int) and fw >= 120):
                rv = json.load(open(p)) if os.path.exists(p) else {}
                retry[iid] = (rv.get('version') if isinstance(rv, dict) else None) or 1
                continue
        have.add(iid)
    st, asked = {}, set()
    for p in glob.glob(f'{D}/state/*.json'):
        v = load(p, {}) or {}
        iid = os.path.basename(p)[:-5]
        st[iid] = v.get('s')
        at = pdate(v.get('at'))
        if v.get('s') == 'later' and at and (NOW - at).days < 2:
            asked.add(iid)   # tapped "Audio summary" in the queue: summarize whatever its source or age
    # "Summarize instead" in the player: rows "s-<id>" in the player's drop-box sheet (saved by the task as
    # DIR/loop.json). Those count as asked too, and their state is set to 'later' so the queue shows them under
    # Audio summaries in Playlist (never To Sort). Rows older than 2 days are ignored.
    sreq, swrites = set(), []
    lj = load(f'{D}/loop.json', {}) or {}
    rows = lj.get('values', []) if isinstance(lj, dict) else (lj if isinstance(lj, list) else [])
    for row in rows:
        cells = [str(c or '').strip() for c in (row or [])]
        ids = [c[2:] for c in cells if re.match(r'^s-[py]-[A-Za-z0-9_-]{6,}$', c)]
        if not ids:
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
        if when and (NOW - when).total_seconds() > 2 * 86400 + 86400:   # +1 day slack for the sheet's own time zone
            continue
        sreq.update(ids)
    for iid in sorted(sreq):
        if st.get(iid) in DONE or iid in have:
            continue
        asked.add(iid)
        if st.get(iid) != 'later':
            sp = f'{D}/state/{iid}.json'
            rv = json.load(open(sp)) if os.path.exists(sp) else None
            w = {'op': 'set', 'collection': 'state', 'doc_id': iid, 'data': {'s': 'later', 'at': NOW.strftime('%Y-%m-%dT%H:%M:%S.000Z')}}
            if isinstance(rv, dict) and rv.get('version'):
                w['if_version'] = rv['version']
            swrites.append(w)
    json.dump(swrites, open(f'{D}/sbatch.json', 'w'))
    if swrites:
        print(f'player asked for {len(swrites)} summaries; state batch: {D}/sbatch.json')
    need = []
    for k in ('podcasts', 'daily', 'wl'):
        for it in (load(f'{D}/feed/{k}.json', {}) or {}).get('items', []):
            if it['id'] in have or st.get(it['id']) in DONE:
                continue
            pub = pdate(it.get('pub'))
            # Segmented show: its episodes are split at the ad breaks, each segment with its own summary.
            isseg = k == 'podcasts' and bool(it.get('audio')) and norm(it.get('ch')) in segon
            if it['id'] not in asked and it['id'] not in retry:
                if not (isseg and pub and (NOW - pub).total_seconds() <= SEGDAYS * 86400):
                    if norm(it.get('ch')) not in on:
                        continue
                    if pub and (NOW - pub).days > MAXDAYS:
                        continue
            if it.get('vid'):
                need.append({'id': it['id'], 'kind': 'yt', 'vid': it['vid'], 'title': it.get('title', ''), 'ch': it.get('ch', ''), 'dur': it.get('dur', 0)})
            elif it.get('audio'):
                need.append({'id': it['id'], 'kind': 'audio', 'audio': it['audio'], 'title': it.get('title', ''), 'ch': it.get('ch', ''), 'dur': it.get('dur', 0)})
            else:   # nothing to transcribe: report it as failed instead of leaving it waiting
                need.append({'id': it['id'], 'kind': 'none', 'title': it.get('title', ''), 'ch': it.get('ch', ''), 'dur': it.get('dur', 0)})
            if it['id'] in retry:
                need[-1]['retry'] = retry[it['id']]
            if isseg and need[-1]['kind'] == 'audio':
                need[-1]['seg'] = True
    # Blog posts (Articles): a summary job has kind "art", a full read-aloud kind "artf". See lqart.py.
    arts = []
    try:
        sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
        import lqart
        arts, aw = lqart.needs(D, have)
        if aw:
            swrites += aw
            json.dump(swrites, open(f'{D}/sbatch.json', 'w'))
            print(f'player asked for {len(aw)} article versions; state batch: {D}/sbatch.json')
    except Exception as e:
        print(f'articles skipped this run: {str(e)[:160]}')
    for a in arts:
        if a['id'] in retry:
            a['retry'] = retry[a['id']]
    need += arts
    json.dump(need, open(f'{D}/need.json', 'w'), indent=1)
    vids = [n['vid'] for n in need if n['kind'] == 'yt']
    open(f'{D}/tx_start.js', 'w').write('window.__runTx(%s)' % json.dumps(vids))
    hrs = sum(float(n['dur'] or 0) for n in need if n['kind'] == 'audio') / 3600
    pods = sum(1 for n in need if n['kind'] == 'audio')
    nolink = sum(1 for n in need if n['kind'] == 'none')
    print(f"segmented shows on: {len(segon)} ({sum(1 for n in need if n.get('seg'))} episodes to split into segments)")
    if arts:
        print(f"articles: {sum(1 for n in arts if n['kind'] == 'art')} to summarize, {sum(1 for n in arts if n['kind'] == 'artf')} to read in full")
    print(f"sources on: {len(on)} | asked for: {len(asked)} | retries: {sum(1 for n in need if n.get('retry'))} | to summarize: {len(need)} ({pods} podcast episodes, about {hrs:.1f} h of audio; {len(vids)} videos; {nolink} with no audio link, marked failed)")


def ensure_whisper(D):
    try:
        import faster_whisper  # noqa
        return
    except Exception:
        pass
    log(D, 'installing faster-whisper')
    subprocess.run([sys.executable, '-m', 'pip', 'install', '-q', '--break-system-packages', 'faster-whisper', 'av<14'], check=True)


MP3_KBPS = [0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320, 0]
MP3_HZ = [44100, 48000, 32000, 0]
FP_AT, FP_LEN = 40, 16      # a fingerprint is 16 bytes taken 40 bytes into a frame (past its header and side info)
FP_SECS = (1, 3, 6, 10, 15, 25, 40, 60)   # seconds after a segment's start where fingerprints are taken
DENSE_LEN = 4                # bytes of a frame kept for each entry of the whole-episode map


def fp_table(path):
    """Fingerprints of an MP3 for lining up other copies of the same episode: for every whole second, the offset
    (from the first audio frame) of the frame starting there and 16 bytes of it. Only for plain constant-bit-rate
    MPEG-1 Layer III files, where seconds = bytes / bytes-per-second (the way browsers seek them); anything else
    returns None and the player keeps the measured times."""
    d = open(path, 'rb').read()
    p = 0
    if d[:3] == b'ID3' and len(d) > 10:
        p = 10 + ((d[6] & 127) << 21 | (d[7] & 127) << 14 | (d[8] & 127) << 7 | (d[9] & 127)) + (10 if d[5] & 16 else 0)

    def head(q):
        if q + 4 > len(d) or d[q] != 0xFF or (d[q + 1] & 0xFE) not in (0xFA,):   # MPEG-1 Layer III, with or without CRC
            return None
        bi, si = d[q + 2] >> 4, (d[q + 2] >> 2) & 3
        if not 0 < bi < 15 or si == 3:
            return None
        return MP3_KBPS[bi], MP3_HZ[si], (d[q + 2] >> 1) & 1

    lim = min(len(d), p + 65536)
    while p < lim and not head(p):
        p += 1
    h0 = head(p)
    if not h0:
        return None
    kbps, hz = h0[0], h0[1]
    bps, fd = kbps * 125, 1152 / hz
    rows, q, nf, nxt = [], p, 0, 0
    # The whole-episode map (Dec 17 2026): one entry for every F frames (about a second), 5 bytes each: how many frames
    # past frame i*F the entry's frame is (the first one there whose bytes can be told apart; 255 = none, silence),
    # then 4 bytes of that frame. The player walks its own copy frame by frame and looks these up (see "The
    # whole-episode map" in index.html). d = {F, r: samples per second, n: frames, c: checksum, x: the entries, base64}.
    F = max(1, round(1 / fd))
    dense, want = bytearray(), 0
    # Where an ad the host joined in starts in THIS copy: Megaphone begins every ad with a frame whose bit reservoir is
    # empty (main_data_begin 0), which happens nowhere else in its files (7 of 135,958 frames in a Matt Walsh episode,
    # all of them the first frames of its three ads). ad_cuts puts a segment's ad cut exactly there when one is near.
    zs = []
    while True:
        h = head(q)
        if not h:
            break
        if h[0] != kbps or h[1] != hz:
            return None          # the bit rate changes inside the file: byte offsets would not be times
        side = q + 4 + (0 if d[q + 1] & 1 else 2)
        if nf and side + 2 <= len(d) and not (d[side] << 1 | d[side + 1] >> 7) and (not zs or nf * fd - zs[-1] > 1):
            zs.append(round(nf * fd, 2))
        if nf * fd >= nxt:
            sig = d[q + FP_AT:q + FP_AT + FP_LEN]
            rows.append([q - p, sig.hex() if len(sig) == FP_LEN and len(set(sig)) >= 8 else ''])
            nxt += 1
        while nf >= (want + 1) * F:          # no frame of that second would do
            dense += b'\xff\0\0\0\0'; want += 1
        if nf >= want * F:
            sig = d[q + FP_AT:q + FP_AT + DENSE_LEN]
            if len(sig) == DENSE_LEN and len(set(sig)) >= 3 and nf - want * F < 255:
                dense += bytes([nf - want * F]) + sig; want += 1
        q += 144000 * kbps // hz + h[2]
        nf += 1
    if len(d) - q > 4096 or nf < 100:      # stopped well before the end: not one clean run of frames
        return None
    if abs(nf * fd - (q - p) / bps) > 0.5:
        return None
    chk = 0x811c9dc5                         # FNV-1a of the map's bytes: the player ignores a map that got damaged
    for v in dense:
        chk = ((chk ^ v) * 0x01000193) & 0xffffffff
    return {'n': len(d), 'b': bps, 't': rows, 'z': zs,
            'd': {'F': F, 'r': hz, 'n': nf, 'c': chk, 'x': base64.b64encode(bytes(dense)).decode()}}


def seg_fp(D, iid, segs, ends):
    """Fingerprints for each segment of an episode: [[byte offset, hex], ...] taken 1 to 60 seconds after its start
    and before its own content ends (the ads at its tail differ from copy to copy). None when there is no table."""
    try:
        tab = json.load(open(f'{D}/tx/{iid}.fp'))
        rows = tab['t']
    except Exception:
        return None
    out = []
    for (st, en, _, _), cend in zip(segs, ends):
        stop = min(en, cend if cend > st + 5 else en) - 1
        got = []
        for a in FP_SECS:
            s = int(-(-st // 1)) + a
            if s < stop and s < len(rows) and rows[s][1]:
                got.append(rows[s])
        out.append(got)
    if not any(out):
        return None
    fp = {'n': tab['n'], 'b': tab['b'], 'k': out}
    if tab.get('d'):         # without the map the player lines segments up by their starts alone, as before
        fp['d'] = tab['d']
    return fp


def audio(D):
    os.makedirs(f'{D}/tx', exist_ok=True)
    open(f'{D}/audio.log', 'w').close()
    try:
        need = [n for n in json.load(open(f'{D}/need.json')) if n['kind'] == 'audio']
        if need:
            ensure_whisper(D)
            from faster_whisper import WhisperModel
            model = WhisperModel(os.environ.get('LQ_MODEL', 'base.en'), device='cpu', compute_type='int8', cpu_threads=os.cpu_count() or 2)
            log(D, f'model ready; {len(need)} episodes')
        def _secs(n):
            try:
                return float(n.get('dur') or 0)
            except Exception:
                return 0.0
        need.sort(key=_secs)  # shortest first, so one long recording never holds up the rest
        for n in need:
            out = f"{D}/tx/{n['id']}.json"
            if os.path.exists(out):
                continue
            mp3 = f"{D}/a_{n['id']}.mp3"
            t0 = time.time()
            try:
                req = urllib.request.Request(n['audio'], headers={'User-Agent': 'Mozilla/5.0 (podcast player)'})
                with urllib.request.urlopen(req, timeout=120) as r, open(mp3, 'wb') as f:
                    while True:
                        b = r.read(1 << 20)
                        if not b:
                            break
                        f.write(b)
                if n.get('seg'):     # segmented show: keep fingerprints so the player can line its own copy up
                    try:
                        tab = fp_table(mp3)
                        if tab:
                            json.dump(tab, open(f"{D}/tx/{n['id']}.fp", 'w'), separators=(',', ':'))
                        log(D, f"fingerprints {n['id']}: " + (f"{len(tab['t'])} s" if tab else 'none (not a plain constant-bit-rate MP3)'))
                    except Exception as e:
                        log(D, f"fingerprints {n['id']} failed: {str(e)[:120]}")
                # Long recordings are transcribed in pieces: whisper builds its features for
                # the whole input at once, and a 3 hour file runs the sandbox out of memory.
                from faster_whisper import decode_audio
                SR = 16000
                piece = int(os.environ.get('LQ_PIECE_MIN', '20')) * 60 * SR
                wav = decode_audio(mp3, sampling_rate=SR)
                os.remove(mp3)
                dur = len(wav) / SR
                npieces = max(1, -(-len(wav) // piece))
                rows = []
                for k in range(npieces):
                    off = k * piece
                    segs, _ = model.transcribe(wav[off:off + piece], language='en', vad_filter=True, beam_size=1, condition_on_previous_text=False)
                    rows += [[round(off / SR + s.start, 1), s.text.strip()] for s in segs if s.text.strip()]
                    if npieces > 1:
                        log(D, f"piece {k + 1}/{npieces} of {n['id']} ({(time.time() - t0) / 60:.1f} min so far)")
                del wav
                if not rows:
                    raise RuntimeError('no speech found')
                json.dump(rows, open(out, 'w'))
                open(f"{D}/tx/{n['id']}.dur", 'w').write(str(round(dur, 1)))
                log(D, f"done {n['id']} ({dur / 60:.0f} min audio in {(time.time() - t0) / 60:.1f} min)")
            except Exception as e:
                open(f"{D}/tx/{n['id']}.err", 'w').write(str(e)[:200])
                log(D, f"FAILED {n['id']}: {str(e)[:200]}")
            finally:
                if os.path.exists(mp3):
                    os.remove(mp3)
    except Exception as e:
        log(D, f'STOPPED: {str(e)[:300]}')
    open(f'{D}/audio.done', 'w').write(time.strftime('%H:%M:%S'))


def extract(path):
    raw = open(path).read()
    try:
        arr = json.loads(raw)
    except Exception:
        arr = raw
    texts = [p.get('text', '') for p in arr] if isinstance(arr, list) else [arr if isinstance(arr, str) else json.dumps(arr)]
    out = {}
    for t in texts:
        for m in re.finditer(r'@@BEGIN', t):
            end = t.find('@@END', m.end())
            body = t[m.end():end]
            try:
                out.update(json.loads(body))
            except Exception:
                out.update(json.loads(json.loads('"' + body + '"')))
    return out


def yt(D, f):
    os.makedirs(f'{D}/tx', exist_ok=True)
    need = {n['vid']: n for n in json.load(open(f'{D}/need.json')) if n['kind'] == 'yt'}
    data = extract(f)
    ok = 0
    for vid, n in need.items():
        r = data.get(vid)
        if isinstance(r, dict) and r.get('segs'):
            rows = []
            for ts, t in r['segs']:
                secs = sum(int(x) * 60 ** i for i, x in enumerate(reversed(ts.split(':')))) if ts else 0
                rows.append([secs, t])
            json.dump(rows, open(f"{D}/tx/{n['id']}.json", 'w')); ok += 1
        else:
            open(f"{D}/tx/{n['id']}.err", 'w').write((r or {}).get('err', 'no transcript') if isinstance(r, dict) else 'no transcript')
    print(f'videos: {ok} transcripts, {len(need) - ok} without')


def fmt(t):
    t = int(t); h, m, s = t // 3600, t % 3600 // 60, t % 60
    return f'{h}:{m:02d}:{s:02d}' if h else f'{m}:{s:02d}'


def tsec(v):
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip().strip('[]')
    if not re.fullmatch(r'\d+(:\d{1,2}){0,2}(\.\d+)?', s):
        raise ValueError(f'bad time {v!r}')
    out = 0.0
    for part in s.split(':'):
        out = out * 60 + float(part)
    return out


def seg_len(D, iid, rows, n):
    """Length of the episode in seconds: the audio's own length when known, else the last transcript line."""
    last = max((r[0] for r in rows), default=0)
    try:
        real = float(open(f'{D}/tx/{iid}.dur').read())
    except Exception:
        real = 0
    return max(real, last + 5) if real else max(float(n.get('dur') or 0), last + 5)


MAXAD = 420        # a gap longer than this many seconds between two segments is not trusted to be only ads
MINAD = 8          # a gap shorter than this is not worth a jump
MAXTAIL = 240      # the last segment: more than this left after its end is not trusted to be only ads
TAILGAP = 75       # ... and neither is a stretch of it this long with nothing that sounds like an ad
AD_WORDS = re.compile(r'\.com\b|dot com|promo code|\bcode [a-z]+|percent off|% ?off|sponsor|subscribe|become a member|'
                      r'membership|free trial|\btext \w+ to \d|slash \w+|see terms|terms apply|link in the description', re.I)


def tail_is_ads(rows, en, total):
    """True when everything after `en` (where the summarizer says the last segment's content ends) can be taken for ads,
    plugs or music: it is short, and what is said in it keeps sounding like an ad right to the end. The summarizer has
    ended the last segment at an ad break with show content still to come (Ben Shapiro, Nov 20 2026: 6.5 minutes of
    it), so a tail that is long, or has a long stretch without a web address, code or offer, is played in full."""
    if not MINAD <= total - en <= MAXTAIL:
        return False
    tail = [(t, str(x)) for t, x in rows if t > en + 0.5]
    if not tail:
        return True          # nothing said after it: music
    hits = [t for t, x in tail if AD_WORDS.search(x)]
    if not hits:
        return False
    marks = [en] + hits + [total]
    return max(b - a for a, b in zip(marks, marks[1:])) <= TAILGAP


def ad_cuts(rows, segs, ends, total=0, zs=()):
    """Where the player should leave each segment so the ads at its tail are not played (Ryan, Dec 4 2026): one time
    per segment, 0 = play it to its end. The summarizer's end may be the start of the last line of the show or of the
    first line of the ad, and transcript lines carry only a start time, so the cut is put where the line after the one
    holding that end begins (or, when nothing follows within 30 s, where that line ends at an unhurried reading speed). That
    can leave a few seconds of an ad; it never takes words off the show. The last segment is cut the same way when
    what follows its content is plainly ads (Dec 17 2026; see tail_is_ads), otherwise it plays to the end.
    zs: where ads the host joined in start in this copy (fp_table). When one starts right about where the summarizer
    ended the segment, the cut goes exactly there instead (it used to come a line, about 4 s, into such an ad)."""
    ts = [r[0] for r in rows]
    cuts = []
    for k, ((st, _, _, _), en) in enumerate(zip(segs, ends)):
        last = k == len(segs) - 1
        if last and not (total and tail_is_ads(rows, en, total)):
            cuts.append(0); continue
        nxt = total if last else segs[k + 1][0]
        j = max((i for i, t in enumerate(ts) if t <= en + 0.5), default=None)
        ce = en
        if j is not None:
            said = ts[j] + max(3.0, len(str(rows[j][1]).split()) * 0.5 + 1.5)
            ce = max(en, ts[j + 1] if j + 1 < len(ts) and ts[j + 1] - ts[j] <= 30 else said)
        near = [z for z in zs if en - 6 <= z <= ce + 1.5 and z - st >= MINSEG]
        if near:
            ce = min(near, key=lambda z: abs(z - en))
        ce = round(min(ce, nxt), 1)
        cuts.append(ce if MINAD <= nxt - ce <= MAXAD and ce - st >= MINSEG else 0)
    return cuts


def read_seg(D, iid, n, ends=None, cuts=None):
    """Reads the summarizer's answer for a segmented episode. Returns [(start, end, title, [paragraphs]), ...],
    cleaned so segments are in order, inside the episode and never overlap. Raises ValueError when unusable.
    ends, when given, is filled with where each segment's own content stops (before the ads at its tail);
    cuts, when given, with where the player leaves each segment to skip those ads (see ad_cuts)."""
    rows = json.load(open(f'{D}/tx/{iid}.json'))
    total = seg_len(D, iid, rows, n)
    last = max((r[0] for r in rows), default=0)
    obj = json.load(open(f'{D}/sum/{iid}.json'))
    raw = obj.get('segments') if isinstance(obj, dict) else obj
    if not isinstance(raw, list) or not raw or not all(isinstance(x, dict) for x in raw):
        raise ValueError('no "segments" list')
    segs = []
    for x in raw:
        paras = x.get('paragraphs', x.get('summary'))
        paras = [paras] if isinstance(paras, str) else (paras or [])
        paras = [str(q).strip() for q in paras if str(q).strip()]
        if not paras:
            continue
        st, en = tsec(x.get('start')), tsec(x.get('end'))
        segs.append([st, en, re.sub(r'\s+', ' ', str(x.get('title') or '')).strip()[:60], paras])
    segs.sort(key=lambda q: q[0])
    out, prev = [], 0.0
    for st, en, title, paras in segs:
        st = max(st, prev)
        said = en                    # where the summarizer put this segment's end
        if en >= last - 1:          # the last content line: run to the end of the audio
            en = total
        en = min(en, total)
        if en - st < MINSEG:
            continue
        out.append((round(st, 1), round(en, 1), title or f'Segment {len(out) + 1}', paras))
        prev = en
        tail_from = min(said, total)
    if not out:
        raise ValueError('no usable segments')
    # Ad breaks go at the END of a segment (Ryan, Nov 17 2026): each segment starts where the show's own
    # content resumes and runs right up to the next segment's start, so the ads before it are its tail.
    # The last segment always runs to the end of the audio (Ryan, Nov 20 2026): the summarizer sometimes ends it at
    # the last ad break although show content follows (Ben Shapiro, Nov 20: cut at 58:04 of 64:33, just as the ICC
    # story began), so the player moved on early. Trailing ads or an outro become that segment's tail instead;
    # ad_cuts has the player leave before them when they are plainly ads (Dec 17 2026).
    own = [en for _, en, _, _ in out]
    if ends is not None:
        ends[:] = own
    if cuts is not None:
        # The last segment's own end, for its ad cut only: what the summarizer said, even when that is the last line.
        try:
            zs = json.load(open(f'{D}/tx/{iid}.fp')).get('z') or []
        except Exception:
            zs = []
        cuts[:] = ad_cuts(rows, out, own[:-1] + [tail_from], total, zs)
    out = [(st, out[k + 1][0] if k < len(out) - 1 else total, title, paras)
           for k, (st, en, title, paras) in enumerate(out)]
    covered = sum(en - st for st, en, _, _ in out)
    if covered < 0.3 * total:
        raise ValueError(f'segments cover only {covered / 60:.0f} of {total / 60:.0f} minutes')
    return out


def segcheck(D, iid):
    need = {n['id']: n for n in json.load(open(f'{D}/need.json'))}
    try:
        segs = read_seg(D, iid, need.get(iid, {}))
        bad = [w for w in ('sponsor', 'advertis', 'promo', 'brought to you by', 'discount code')
               if any(w in q.lower() for _, _, t, ps in segs for q in ps + [t])]
        if bad:
            print(f'BAD: the summaries mention ads ({", ".join(bad)})')
            return
        print(f'OK: {len(segs)} segments, ' + ', '.join(f'{fmt(st)}-{fmt(en)}' for st, en, _, _ in segs))
    except Exception as e:
        print(f'BAD: {str(e)[:200]}')


def chunks(D):
    os.makedirs(f'{D}/chunks', exist_ok=True)
    need = {n['id']: n for n in json.load(open(f'{D}/need.json'))}
    jobs = []
    for p in sorted(glob.glob(f'{D}/tx/*.json')):
        iid = os.path.basename(p)[:-5]
        n = need.get(iid)
        if not n:
            continue
        rows = json.load(open(p))
        end = max((r[0] for r in rows), default=0)
        if n.get('seg'):
            body = [f"TITLE: {n['title']}\nSOURCE: {n['ch']}\nLENGTH: {fmt(seg_len(D, iid, rows, n))}\n"
                    "SEGMENT TIMES: each segment's start is the time of the first line where the show's own content "
                    "resumes AFTER an ad break (never the time of an ad, sponsor read or break bumper); its end is the "
                    "last line of show content before the next ad break. Ads must never be at the start of a segment.\n"]
            body += [f'[{fmt(t)}] {x}' for t, x in rows]
            open(f'{D}/chunks/{iid}.txt', 'w').write('\n'.join(body))
            jobs.append({'id': iid, 'seg': True, 'file': f'{D}/chunks/{iid}.txt', 'out': f'{D}/sum/{iid}.json',
                         'chars': sum(len(x) for _, x in rows), 'minutes': round(end / 60)})
            continue
        k = max(1, round(max(end, n.get('dur') or 0) / PART))
        size = max(end, 1) / k
        parts = [[] for _ in range(k)]
        for t, x in rows:
            parts[min(k - 1, int(t // size))].append((t, x))
        parts = [q for q in parts if q]
        starts = [q[0][0] for q in parts]
        body = [f"TITLE: {n['title']}\nSOURCE: {n['ch']}\nPARTS: {len(parts)}\n"]
        for j, q in enumerate(parts):
            body.append(f"\n## PART {j + 1} (starts {fmt(q[0][0])})\n" + ' '.join(x for _, x in q))
        open(f'{D}/chunks/{iid}.txt', 'w').write('\n'.join(body))
        json.dump(starts, open(f'{D}/chunks/{iid}.starts', 'w'))
        jobs.append({'id': iid, 'parts': len(parts), 'file': f'{D}/chunks/{iid}.txt', 'out': f'{D}/sum/{iid}.json', 'chars': sum(len(x) for _, x in rows), 'short': max(end, n.get('dur') or 0) <= SHORT})
    # Ryan, Dec 20 2026: podcasts are summarized before articles (blog posts), then the rest. Ids sort b- before
    # p-, so without this the articles came first.
    rank = lambda j: 0 if j['id'].startswith('p-') else 1 if j['id'].startswith('y-') else 2
    jobs.sort(key=rank)   # stable: keeps the old order within each kind
    os.makedirs(f'{D}/sum', exist_ok=True)
    json.dump(jobs, open(f'{D}/jobs.json', 'w'), indent=1)
    print(f'{len(jobs)} transcripts ready to summarize:', ', '.join(f"{j['id']} (segments)" if j.get('seg') else f"{j['id']} ({j['parts']} parts)" for j in jobs))


def finalize(D):
    need = json.load(open(f'{D}/need.json'))
    writes, okn, errs = [], 0, []
    now = ISO(NOW)
    for n in need:
        iid = n['id']
        sp, stp = f'{D}/sum/{iid}.json', f'{D}/chunks/{iid}.starts'
        doc = None
        if n.get('seg') and os.path.exists(sp):
            try:
                p, sg, ends, cuts = [], [], [], []
                segs = read_seg(D, iid, n, ends, cuts)
                for st, en, title, paras in segs:
                    sg.append([st, en, len(p), title])
                    p += [[round(st + (en - st) * j / len(paras)), x] for j, x in enumerate(paras)]
                doc = {'p': p, 'sg': sg, 'at': now, 'src': n['kind'], 'dur': n.get('dur') or 0}
                if any(cuts):
                    doc['ce'] = cuts      # where each segment's ads begin: the player jumps from there to the next segment
                fp = seg_fp(D, iid, segs, ends)
                if fp:
                    doc['fp'] = fp
                okn += 1
            except Exception as e:
                # Segments unusable: keep whatever paragraphs there are as an ordinary summary.
                try:
                    obj = json.load(open(sp))
                    raw = obj.get('segments') if isinstance(obj, dict) else obj
                    paras = []
                    for x in raw or []:
                        q = x.get('paragraphs', x.get('summary')) if isinstance(x, dict) else x
                        paras += [q] if isinstance(q, str) else list(q or [])
                    paras = [str(x).strip() for x in paras if str(x).strip()]
                    rows = json.load(open(f'{D}/tx/{iid}.json'))
                    end = max((r[0] for r in rows), default=0)
                    if paras:
                        doc = {'p': [[round(end * j / len(paras)), x] for j, x in enumerate(paras)], 'at': now, 'src': n['kind'], 'dur': n.get('dur') or 0}
                        okn += 1
                except Exception:
                    pass
                errs.append(f'{iid}: segments unusable ({str(e)[:80]}), ' + ('saved as a plain summary' if doc else 'no summary'))
        elif os.path.exists(sp) and os.path.exists(stp):
            try:
                paras = json.load(open(sp))
                if isinstance(paras, dict):
                    paras = paras.get('paragraphs') or paras.get('p') or []
                starts = json.load(open(stp))
                paras = [str(x).strip() for x in paras if str(x).strip()]
                if paras:
                    if len(paras) != len(starts):   # spread the start times evenly if the count drifted
                        starts = [starts[min(len(starts) - 1, round(j * len(starts) / len(paras)))] for j in range(len(paras))]
                    doc = {'p': [[round(t), x] for t, x in zip(starts, paras)], 'at': now, 'src': n['kind'], 'dur': n.get('dur') or 0}
                    okn += 1
            except Exception as e:
                errs.append(f'{iid}: bad summary ({e})')
        if n['kind'] == 'artf' and os.path.exists(f'{D}/art/{iid}.json'):
            art = json.load(open(f'{D}/art/{iid}.json'))
            doc = {'p': art['p'], 'at': now, 'src': 'art', 'full': 1, 'dur': art.get('dur') or 0}
            okn += 1
        if doc is None and n['kind'] in ('art', 'artf') and os.path.exists(f'{D}/tx/{iid}.err'):
            reason = open(f'{D}/tx/{iid}.err').read().strip()[:160]
            doc = {'err': reason, 'at': now, 'src': 'art'}
            errs.append(f'{iid}: {reason}')
        if doc is None and n['kind'] == 'none':
            doc = {'err': 'no audio link', 'at': now}
            errs.append(f'{iid}: no audio link')
        if doc is None and n['kind'] not in ('art', 'artf') and os.path.exists(f'{D}/tx/{iid}.err'):
            reason = open(f'{D}/tx/{iid}.err').read().strip()[:120]
            # Retry on later nights unless it plainly has no transcript; give up after 2 days.
            pub = None
            for k in ('podcasts', 'daily', 'wl'):
                for it in (load(f'{D}/feed/{k}.json', {}) or {}).get('items', []):
                    if it['id'] == iid:
                        pub = pdate(it.get('pub'))
            # Reasons the Mac transcriber settles for good (nothing to transcribe) are shown as they are.
            settled = ('not yet released', 'no speech found', 'too long to transcribe', 'still streaming')
            if 'no transcript' in reason:
                doc = {'err': 'no transcript available', 'at': now}
            elif any(k in reason for k in settled):
                doc = {'err': reason, 'at': now}
            elif pub and (NOW - pub).days >= 2:
                doc = {'err': 'could not be transcribed: ' + reason, 'at': now}
            errs.append(f'{iid}: {reason}')
        if doc is not None:
            if doc.get('p') and not doc.get('full'):   # spoken first by speak(), here and in the audio publisher
                intro = intro_for(D, iid)
                if intro:
                    doc['in'] = intro
            w = {'op': 'set', 'collection': 'deep', 'doc_id': iid, 'data': doc}
            if n.get('retry'):
                w['if_version'] = n['retry']
                if doc.get('err') and not str(doc['err']).startswith(WAITING):
                    doc['retried'] = True
            writes.append(w)
    files = []
    for b in range(0, len(writes), 40):
        f = f'{D}/batch_{b // 40}.json'
        json.dump(writes[b:b + 40], open(f, 'w'))
        files.append(f)
    print(f'summaries written: {okn} | problems: {errs or "none"} | batch files: {files or "none"}')


# Dec 18 2026 (Ryan): the voice is Piper "Ryan high", spoken 1.5 times faster by the voice itself. He listens at
# high speed, and the old voice (Lessac medium, stretched by the phone) was hard to follow there; of seven samples
# he picked this one. Speech made fast is cleaner than speech sped up afterwards, so he can set the player lower.
# Dec 20 2026 (Ryan): 1.5 was too fast; he chose to record new summaries slower, so 1.2 (older recordings stay as made).
VOICE_URL = 'https://github.com/rhasspy/piper/releases/download/v0.0.2/voice-en-us-ryan-high.tar.gz'
VOICE_FILE = 'en-us-ryan-high.onnx'
VOICE_SPEED = 1.2   # how much faster than its normal pace the voice speaks (pauses between sentences stay as they are)
GAP = 0.7           # seconds of silence between paragraphs
AUDIO_TAG = '&c=0'  # on every recording's address: this file has no chime of its own (the player adds one)


_ONES = 'zero one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen nineteen'.split()
_TENS = 'zero ten twenty thirty forty fifty sixty seventy eighty ninety'.split()


def _words(n):
    """A whole number (0 to 999 trillion) in words: 1889 -> 'one thousand eight hundred eighty-nine'."""
    if n < 20:
        return _ONES[n]
    if n < 100:
        return _TENS[n // 10] + ('-' + _ONES[n % 10] if n % 10 else '')
    if n < 1000:
        return _ONES[n // 100] + ' hundred' + (' ' + _words(n % 100) if n % 100 else '')
    for size, name in ((10 ** 12, 'trillion'), (10 ** 9, 'billion'), (10 ** 6, 'million'), (1000, 'thousand')):
        if n >= size:
            return _words(n // size) + ' ' + name + (' ' + _words(n % size) if n % size else '')
    return str(n)


def _year(n):
    """A year the way people say it: 1889 'eighteen eighty-nine', 1905 'nineteen oh five', 1900 'nineteen hundred',
    2005 'two thousand five', 2026 'twenty twenty-six'."""
    hi, lo = divmod(n, 100)
    if 2000 <= n < 2010:
        return _words(n)
    if lo == 0:
        return _words(hi) + ' hundred'
    return _words(hi) + ' ' + ('oh ' + _ONES[lo] if lo < 10 else _words(lo))


def _plural(w):
    """'eighty' -> 'eighties', 'hundred' -> 'hundreds' (for decades: 1980s, '90s)."""
    return w[:-1] + 'ies' if w.endswith('y') else w + 's'


def _num(txt):
    """A number as written ('1,889', '83.3') in words; the decimals are read digit by digit."""
    whole, _, frac = txt.replace(',', '').partition('.')
    out = _words(int(whole or 0))
    return out + (' point ' + ' '.join(_ONES[int(d)] for d in frac) if frac else '')


def spoken(text):
    """Rewrites numbers so the voice reads them naturally (Ryan, Dec 8 2026: years came out as 'one thousand eight
    hundred eighty-nine'). The voice (Piper with espeak) reads every bare number as a count and '$1,889' as
    'dollar one thousand...'. Handles money, decades and years; other numbers are left to the voice."""
    scale = r'(?:\s+(thousand|million|billion|trillion))?'
    def money(m):
        whole, frac, big = m.group(1), m.group(2), m.group(3)
        if big:
            return _num(whole + (frac or '')) + ' ' + big + ' dollars'
        n = int(whole.replace(',', ''))
        out = _words(n) + (' dollar' if n == 1 else ' dollars')
        if frac and len(frac) == 3 and frac != '.00':
            c = int(frac[1:])
            out += ' and ' + _words(c) + (' cent' if c == 1 else ' cents')
        elif frac and len(frac) != 3:
            out = _num(whole + frac) + ' dollars'
        return out
    text = re.sub(r'\$\s?(\d[\d,]*)(\.\d+)?' + scale + r'\b', money, text)
    # Decades: 1980s -> nineteen eighties, 1900s -> nineteen hundreds, 2000s -> two thousands, '90s -> nineties.
    def decade(m):
        y = int(m.group(1))
        w = _year(y) if y % 1000 else _words(y)
        return _plural(w)
    text = re.sub(r'(?<![\d,.])(1[1-9]\d0|20\d0)[\u2019\']?s\b', decade, text)
    text = re.sub(r'(?<![\w\d])[\u2019\'](\d)0s\b', lambda m: _plural(_TENS[int(m.group(1))]), text)
    # Year ranges with a dash: 1914-1918 or 1914\u20131918 -> 'nineteen fourteen to nineteen eighteen'.
    text = re.sub(r'(?<![\d,.$\-/:])\b(1[1-9]\d\d|20\d\d)\s?[-\u2013\u2014]\s?(1[1-9]\d\d|20\d\d)\b(?![\d,]\d|\.\d|%|[\-/:]\d)',
                  lambda m: _year(int(m.group(1))) + ' to ' + _year(int(m.group(2))), text)
    # Years: a lone four-digit number from 1100 to 2099 (not part of a larger number, a decimal, an amount or a code).
    text = re.sub(r'(?<![\d,.$\-/:])\b(1[1-9]\d\d|20\d\d)\b(?![\d,]\d|\.\d|%|[\-/:]\d)',
                  lambda m: _year(int(m.group(1))), text)
    # 'a eighty-three million dollars' -> 'an eighty-three million dollars'
    text = re.sub(r'\b([Aa]) (?=(?:eight|eleven|eighteen)\b|eighty\b|eighty-)', r'\1n ', text)
    return text


def ensure_voice():
    vd = os.path.expanduser('~/.cache/lqvoice')
    onnx = f'{vd}/{VOICE_FILE}'
    try:
        import piper  # noqa
    except Exception:
        subprocess.run([sys.executable, '-m', 'pip', 'install', '-q', '--break-system-packages', 'piper-tts'], check=True)
    if not os.path.exists(onnx):
        os.makedirs(vd, exist_ok=True)
        subprocess.run(f'curl -sL {VOICE_URL} | tar xz -C {vd}', shell=True, check=True)
    from piper import PiperVoice
    return PiperVoice.load(onnx)


def say_one(voice, iid, paras, outdir):
    """Reads the paragraphs into outdir/<id>.mp3; returns (paragraph start seconds, total seconds, hash).
    Dec 8 2026 (Ryan): no chime in the file any more. The podcast player plays its own chime between items, so the
    break is there even when a recording is missing and the phone's voice reads instead. Files made this way are
    marked with &c=0 on their address (see AUDIO_TAG), so the player knows not to expect a chime inside them."""
    import wave, hashlib, tempfile
    tmp = tempfile.mkdtemp()
    starts, t, wavs, rate = [], 0.0, [], 22050
    from piper.config import SynthesisConfig
    cfg = SynthesisConfig(length_scale=1 / VOICE_SPEED)
    for j, x in enumerate(paras):
        w = f'{tmp}/{j}.wav'
        with wave.open(w, 'wb') as f:
            voice.synthesize_wav(spoken(x), f, syn_config=cfg)
        with wave.open(w) as f:
            rate = f.getframerate(); d = f.getnframes() / rate
        starts.append(round(t, 2))
        wavs.append(w); t += d + GAP
    lst = f'{tmp}/list.txt'
    gap = f'{tmp}/gap.wav'
    subprocess.run(['ffmpeg', '-loglevel', 'error', '-y', '-f', 'lavfi', '-i', f'anullsrc=r={rate}:cl=mono', '-t', str(GAP), gap], check=True)
    with open(lst, 'w') as f:
        for j, w in enumerate(wavs):
            f.write(f"file '{w}'\n")
            if j < len(wavs) - 1:
                f.write(f"file '{gap}'\n")
    os.makedirs(outdir, exist_ok=True)
    subprocess.run(['ffmpeg', '-loglevel', 'error', '-y', '-f', 'concat', '-safe', '0', '-i', lst, '-ac', '1', '-c:a', 'libmp3lame', '-b:a', '64k', f'{outdir}/{iid}.mp3'], check=True)
    h = hashlib.sha1(('ryan15 ' + ' '.join(paras)).encode()).hexdigest()[:8]
    return starts, round(t - GAP, 1), h


def intro_for(D, iid, cache={}):
    """'<title>, from <show or channel>.' spoken at the very start of each summary (Ryan, Nov 26 2026).
    Title and source come from need.json, else from the feed lists. Empty when neither is known."""
    if D not in cache:
        m = {}
        for k in ('podcasts', 'daily', 'wl', 'art'):
            for it in (load(f'{D}/feed/{k}.json', {}) or {}).get('items', []):
                m[it.get('id')] = (it.get('title') or '', it.get('ch') or '')
        for n in load(f'{D}/need.json', []) or []:
            if n.get('title') or n.get('ch'):
                m[n.get('id')] = (n.get('title') or '', n.get('ch') or '')
        cache[D] = m
    t, ch = (re.sub(r'\s+', ' ', str(x)).strip() for x in cache[D].get(iid, ('', '')))
    t = re.sub(r'\s*[|\u2022]\s*', ', ', t).strip(' ,')
    if t and ch:
        return f'{t}, from {ch}.'
    return f'{t}.' if t else (f'From {ch}.' if ch else '')


def with_intro(D, iid, paras, doc=None):
    """The first paragraph read with the title and source before it. The paragraph count and start
    times stay the same, so segment 1's summary (and Play from here) still begins at 0 with the intro.
    The intro kept in the summary document ('in', written by finalize) comes first: the audio publisher
    downloads only the summaries, not the feeds, so it cannot look titles up itself."""
    i = (doc or {}).get('in') or intro_for(D, iid)
    return [f'{i} {paras[0]}'] + paras[1:] if i and paras else paras


def speak(D, repo=None):
    """Turns saved summaries into real audio (DIR/aout/<id>.mp3, published in the player's repo under a/).
    Only the audio publisher runs this. For every summary in DIR/deep that has no recording it makes one and
    writes update batches DIR/abatch_*.json (pinned to the versions downloaded) that add sa/ss/sd.

    Dec 22, 2026: 'sa' means "this recording is published". The queue page and the player both rely on that, so
    the summaries run no longer records anything or writes sa (it used to, hours before the file existed, and the
    player then offered summaries it could not load). With REPO given, a summary whose document has sa but whose
    file REPO/a/<id>.mp3 is missing is recorded again, so a recording that never got published heals itself."""
    out = f'{D}/aout'
    if not repo:
        # Without the player's repository nothing recorded here could be published, so nothing is recorded and no
        # sa is handed out. (The summaries task and the retired first publisher still call "speak DIR".)
        for f in glob.glob(f'{D}/abatch_*.json'):
            os.remove(f)
        print('audio made: 0 | update batch files: none | recordings are made only by the audio publisher (speak DIR REPO)')
        return
    voice = None
    done = 0
    healed = 0
    ups = []
    for path in sorted(glob.glob(f'{D}/deep/*.json')):
        raw = json.load(open(path))
        doc = raw.get('data', raw) if isinstance(raw, dict) else {}
        ver = (raw.get('version') if isinstance(raw, dict) else None) or 1   # deep docs are written once, so version 1 unless audio was added
        iid = os.path.basename(path)[:-5]
        if not doc.get('p'):
            continue
        if doc.get('sa'):
            if os.path.exists(f'{repo}/a/{iid}.mp3'):
                continue
            healed += 1
        voice = voice or ensure_voice()
        paras = [x for _, x in doc['p']]
        if not doc.get('full'):
            paras = with_intro(D, iid, paras, doc)
        ss, sd, h = say_one(voice, iid, paras, out)
        ups.append({'op': 'update', 'collection': 'deep', 'doc_id': iid, 'if_version': ver,
                    'data': {'sa': f'a/{iid}.mp3?v={h}{AUDIO_TAG}', 'ss': ss, 'sd': sd}})
        done += 1
    for f in glob.glob(f'{D}/abatch_*.json'):
        os.remove(f)
    files = []
    for b in range(0, len(ups), 40):
        f = f'{D}/abatch_{b // 40}.json'
        json.dump(ups[b:b + 40], open(f, 'w'))
        files.append(f)
    print(f'audio made: {done} (of them {healed} had an address but no published file) | update batch files: {files or "none"} | audio folder: {out}')


def audit(D, repo):
    """After a publish: every summary that claims a recording (sa, in the database copy DIR/deep or in this run's
    DIR/abatch_*.json) must have its file in REPO/a/. Prints AUDIT OK, or AUDIT MISSING with the ids."""
    ids = set()
    for path in glob.glob(f'{D}/deep/*.json'):
        raw = json.load(open(path))
        doc = raw.get('data', raw) if isinstance(raw, dict) else {}
        if doc.get('p') and doc.get('sa'):
            ids.add(os.path.basename(path)[:-5])
    for bf in glob.glob(f'{D}/abatch_*.json'):
        ids |= {w['doc_id'] for w in json.load(open(bf)) if (w.get('data') or {}).get('sa')}
    missing = sorted(i for i in ids if not os.path.exists(f'{repo}/a/{i}.mp3'))
    print(f'AUDIT OK: {len(ids)} summaries with a recording, every file is in a/' if not missing
          else f'AUDIT MISSING: {len(missing)} of {len(ids)} have no file in a/: {" ".join(missing[:40])}')


def publish(D, repo):
    """Copies DIR/aout/*.mp3 into REPO/a/ and removes audio for items that no longer have a summary."""
    import shutil
    dst = f'{repo}/a'
    os.makedirs(dst, exist_ok=True)
    keep = {os.path.basename(p)[:-5] for p in glob.glob(f'{D}/deep/*.json')}
    for bf in glob.glob(f'{D}/batch_*.json'):
        keep |= {w['doc_id'] for w in json.load(open(bf))}
    # Ids another publisher run put on GitHub while this one was working (see push): its files are newer than this
    # run's copy of the database, so they are neither removed nor rewritten here.
    theirs = set(load(f'{D}/theirs.json', []) or [])
    keep |= theirs
    n = 0
    for p in glob.glob(f'{D}/aout/*.mp3'):
        shutil.copy(p, dst); n += 1
    gone = 0
    for p in glob.glob(f'{dst}/*.mp3'):
        if os.path.basename(p)[:-4] not in keep:
            os.remove(p); gone += 1
    # Next to each audio file, a small a/<id>.json {sm, sa, ss} lets the player turn an episode it asked to have
    # summarized ("Summarize instead") into its summary without a new Play all. Recent failures get {err}.
    docs = {}
    for path in glob.glob(f'{D}/deep/*.json'):
        raw = json.load(open(path))
        docs[os.path.basename(path)[:-5]] = dict(raw.get('data', raw) if isinstance(raw, dict) else {})
    for bf in glob.glob(f'{D}/batch_*.json') + glob.glob(f'{D}/abatch_*.json'):
        for w in json.load(open(bf)):
            docs.setdefault(w['doc_id'], {}).update(w.get('data') or {})
    js = 0
    for iid, doc in docs.items():
        out, at = None, pdate(doc.get('at'))
        if doc.get('p') and doc.get('sa') and os.path.exists(f'{dst}/{iid}.mp3'):
            out = {'sm': doc['p'], 'sa': doc['sa'], 'ss': doc.get('ss') or []}
            if isinstance(doc.get('im'), list) and doc['im']:
                out['im'] = doc['im']   # tweet pictures by paragraph range, shown by the player (Dec 18, 2026)
            if doc.get('sg'):
                out['sg'] = doc['sg']
                if doc.get('fp'):
                    out['fp'] = doc['fp']
                if doc.get('ce'):
                    out['ce'] = doc['ce']
        elif doc.get('err') and not doc.get('p') and at and (NOW - at).days < 3:
            out = {'err': str(doc['err'])[:200]}
        if out is not None and iid not in theirs:
            jp = f'{dst}/{iid}.json'
            # Episodes measured before Dec 17 2026 have no whole-episode map in the queue; for those still playing
            # that day it was added to their a/<id>.json by hand, from the very copy that was measured (same size, same
            # fingerprints), along with ad cuts put exactly on the ads' first frames. Keep both while the queue's
            # record has no map of its own.
            try:
                old = json.load(open(jp)) if out.get('fp') and not out['fp'].get('d') else None
                if (old and (old.get('fp') or {}).get('d') and old['fp'].get('n') == out['fp'].get('n')
                        and old['fp'].get('k') == out['fp'].get('k') and old.get('sg') == out.get('sg')):
                    out['fp'] = dict(out['fp'], d=old['fp']['d'])
                    if old.get('ce'):
                        out['ce'] = old['ce']
            except Exception:
                pass
            new = json.dumps(out, separators=(',', ':'))
            if not os.path.exists(jp) or open(jp).read() != new:
                open(jp, 'w').write(new); js += 1
    for p in glob.glob(f'{dst}/*.json'):
        if os.path.basename(p)[:-5] not in docs and os.path.basename(p)[:-5] not in theirs:
            os.remove(p); gone += 1
    print(f'copied {n}, wrote {js} summary files, removed {gone} old')


def _git(repo, *args, check=True):
    r = subprocess.run(['git', '-C', repo, *args], capture_output=True, text=True)
    if check and r.returncode:
        raise RuntimeError(f'git {" ".join(args)}: {(r.stderr or r.stdout).strip()[-300:]}')
    return r


def push(D, repo):
    """Commits REPO/a and pushes it to main. Prints one line: PUSHED <commit>, NOTHING TO PUSH, or PUSH FAILED: <why>.

    Dec 24, 2026: several things start the publisher (the summaries run, the tweets run, the Old Mac, the queue
    page, the backup schedule), so two runs often record the same new summaries at once. Both then add
    a/<id>.mp3 under the same name, the second push is refused, and a rebase cannot merge two recordings. So when
    main has moved, this run steps aside for whatever the other run already published: it takes main as it is,
    drops its own recording (and its sa update in DIR/abatch_*.json) for every id the other run published, lays
    the recordings only it has on top, and pushes again. The other run writes sa for the ones it published; if it
    never does, the next run sees a summary without sa and records it again."""
    try:
        own = _git(repo, 'rev-parse', 'HEAD').stdout.strip()
        theirs = set(load(f'{D}/theirs.json', []) or [])
        why, dropped = '', 0
        for attempt in range(6):
            _git(repo, 'add', '-A', 'a')
            if _git(repo, 'diff', '--cached', '--quiet', check=False).returncode:
                _git(repo, 'commit', '-q', '-m', 'Summary audio')
            _git(repo, 'fetch', '-q', 'origin', 'main', check=False)
            if _git(repo, 'rev-list', '--count', 'origin/main..HEAD').stdout.strip() == '0':
                left = sorted(glob.glob(f'{D}/abatch_*.json'))
                print(f'NOTHING TO PUSH: main already has everything | update batch files left: {left or "none"}')
                return
            r = _git(repo, 'push', '-q', 'origin', 'HEAD:main', check=False)
            if not r.returncode:
                left = sorted(glob.glob(f'{D}/abatch_*.json'))
                print(f'PUSHED {_git(repo, "rev-parse", "--short", "HEAD").stdout.strip()} | dropped {dropped} of its own recordings that '
                      f'another run had already published | update batch files left: {left or "none"}')
                return
            why = (r.stderr or r.stdout).strip()[-300:]
            f = _git(repo, 'fetch', '-q', 'origin', 'main', check=False)
            if f.returncode or not _git(repo, 'rev-list', '--count', 'HEAD..origin/main').stdout.strip().strip('0'):
                time.sleep(15 * (attempt + 1))   # main did not move: the network or GitHub, so wait and try again
                continue
            # main moved. Only ever discard this run's own "a/" commits.
            other = [x for x in _git(repo, 'diff', '--name-only', 'origin/main...HEAD').stdout.split() if not x.startswith('a/')]
            if other:
                raise RuntimeError(f'the local branch changes files outside a/ ({other[:3]}), so it was left alone')
            base = _git(repo, 'merge-base', 'HEAD', 'origin/main').stdout.strip()
            moved = {os.path.basename(x).rsplit('.', 1)[0] for x in _git(repo, 'diff', '--name-only', base, 'origin/main', '--', 'a').stdout.split()}
            mine = {os.path.basename(x)[:-4] for x in glob.glob(f'{D}/aout/*.mp3')}
            lost = {i for i in mine if _git(repo, 'diff', '--quiet', base, 'origin/main', '--', f'a/{i}.mp3', check=False).returncode}
            dropped += len(lost)
            for i in lost:
                os.remove(f'{D}/aout/{i}.mp3')
            for bf in glob.glob(f'{D}/abatch_*.json'):
                ws = [w for w in json.load(open(bf)) if w.get('doc_id') not in lost]
                if ws:
                    json.dump(ws, open(bf, 'w'))
                else:
                    os.remove(bf)
            theirs |= lost | (moved - mine)
            json.dump(sorted(theirs), open(f'{D}/theirs.json', 'w'))
            _git(repo, 'reset', '-q', '--hard', 'origin/main')
            publish(D, repo)
        print(f'PUSH FAILED: {why or "main kept moving"} (this run started from {own[:7]})')
    except Exception as e:
        print(f'PUSH FAILED: {str(e)[:400]}')


if __name__ == '__main__':
    cmd, D = sys.argv[1], sys.argv[2].rstrip('/')
    {'prep': lambda: prep(D), 'audio': lambda: audio(D), 'yt': lambda: yt(D, sys.argv[3]),
     'chunks': lambda: chunks(D), 'finalize': lambda: finalize(D), 'segcheck': lambda: segcheck(D, sys.argv[3]),
     'speak': lambda: speak(D, sys.argv[3] if len(sys.argv) > 3 else None),
     'publish': lambda: publish(D, sys.argv[3]), 'push': lambda: push(D, sys.argv[3]), 'audit': lambda: audit(D, sys.argv[3])}[cmd]()
