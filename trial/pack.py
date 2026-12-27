"""Makes listening-trial-copy.json: the queue page, its files and a copy of its data, for the trial's /setup page.
   python3 -I pack.py SITE_FOLDER OUT.json COLLECTION=FILE [COLLECTION=FILE ...]   (FILE: one {"id","data"} per line)
   For the switch itself: --live (Refresh and the summary buttons work; the page's own notes come along) and
   --task OLD_ID=NEW_ID for each scheduled task that was replaced.
The result is private. Never commit it: this repository is public."""
import base64, gzip, json, os, sys
args = sys.argv[1:]
live = '--live' in args
if live: args.remove('--live')
tasks = []
while '--task' in args:
    i = args.index('--task'); tasks.append(args[i + 1].split('=', 1)); del args[i:i + 2]
site = args[0]
page, out, parts = open(os.path.join(site, 'index.html'), encoding='utf-8').read(), args[1], args[2:]
def swap(a, b):
    global page
    assert page.count(a) == 1, (page.count(a), a[:60])
    page = page.replace(a, b)
swap("const PLAYER_URL = 'https://g1h2b3g4b5.github.io/podcast-player/';", "const PLAYER_URL = location.origin + '/';")
for old, new in tasks:
    assert old in page, old
    page = page.replace(old, new)
LATER = "This job is not connected to the new site yet. Tell Claude in the Listening Queue project." if live else "Your current queue still does this. It starts here once the real queue moves over."
swap("catch (e) { note('summary', e);", "catch (e) { if (e && e.code === 'not_connected') { if (!auto) toast('" + LATER + "'); return; } note('summary', e);")
swap("const c = (e && (e.code || e.message)) || 'error';\n    // Dec 22", "const c = (e && (e.code || e.message)) || 'error';\n    if (c === 'not_connected') { vidBusy = false; if (btn) { btn.disabled = false; btn.textContent = '\\u21bb Start video summaries'; } if (!auto) toast('" + LATER + "'); return; }\n    // Dec 22")
if not live: swap("  if (!db || refreshBusy || refreshRunning()) return;", "  if (!db || refreshBusy || refreshRunning()) return;\n  if (window.LQ_TRIAL) { window.ltPull(); toast('" + LATER + "'); return; }")
first = page.index('<script>')
page = page[:first] + '<script src="/shim.js"></script>\n' + page[first:]
end = page.rindex('</script>') + len('</script>')
page = page[:end] + '\n<script src="/glue.js"></script>' + page[end:]
# Working notes of the background jobs, and the ids of the real sheet and form. Task ids can stay: without a key nothing starts.
SKIP = {'nightly', 'cleaner', 'transcripts', 'ytrepl', 'healthDesk', 'healthPhone', 'vidPushErr', 'vidPushLog', 'loop', 'manualRefresh', 'sumLog', 'loopSeen'}
if live: SKIP -= {'loopSeen', 'sumLog', 'vidPushLog', 'vidPushErr', 'healthDesk', 'healthPhone'}
docs = []
for p in parts:
    col, f = p.split('=', 1)
    for line in open(f, encoding='utf-8'):
        d = json.loads(line)
        if live and col == 'config' and d['id'] == 'loop':   # the player's "Send to email" goes on to this form (worker.js mailOn)
            docs.append(['config/mailform', json.dumps({'f': d['data']['formId'], 'e': str(d['data']['entry'])})])
        if col == 'config' and (d['id'] in SKIP or d['id'].startswith('vs-')): continue
        docs.append([col + '/' + d['id'], json.dumps(d['data'], ensure_ascii=False, separators=(',', ':'))])
docs.append(['config/loop', json.dumps({'sheetId': 'trial', 'formId': 'trial', 'entry': '1'})])
files = []
for d in ('search', 'fun'):
    for n in sorted(os.listdir(os.path.join(site, d))):
        b = open(os.path.join(site, d, n), 'rb').read()
        if n.endswith('.json'): json.loads(b); b = gzip.compress(b, 9, mtime=0)
        files.append([d + '/' + n, base64.b64encode(b).decode()])
json.dump({'kind': 'listening-trial', 'page': page, 'docs': docs, 'files': files}, open(out, 'w', encoding='utf-8'), ensure_ascii=False)
print(len(docs), 'documents,', len(files), 'files, page', len(page))
