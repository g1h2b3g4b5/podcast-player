"""Makes listening-trial-copy.json: the queue page and a copy of its data, for the trial's /setup page.
   python3 -I pack.py queue.html OUT.json COLLECTION=FILE [COLLECTION=FILE ...]   (FILE: one {"id","data"} per line)
The result is private. Never commit it: this repository is public."""
import json, sys
page, out, parts = open(sys.argv[1], encoding='utf-8').read(), sys.argv[2], sys.argv[3:]
def swap(a, b):
    global page
    assert page.count(a) == 1, (page.count(a), a[:60])
    page = page.replace(a, b)
swap("const PLAYER_URL = 'https://g1h2b3g4b5.github.io/podcast-player/';", "const PLAYER_URL = location.origin + '/';")
swap('async function fireSummary(auto){', "async function fireSummary(auto){ if (window.LQ_TRIAL) { if (!auto) toast('The trial does not make new summaries. This item waits.'); return; }")
first = page.index('<script>')
page = page[:first] + '<script src="/shim.js"></script>\n' + page[first:]
end = page.rindex('</script>') + len('</script>')
page = page[:end] + '\n<script src="/glue.js"></script>' + page[end:]
# Working notes of the background jobs, and the ids that would start real tasks or write to the real form.
SKIP = {'nightly', 'cleaner', 'transcripts', 'ytrepl', 'healthDesk', 'healthPhone', 'vidPush', 'vidPushErr', 'vidPushLog', 'vidDoneMac', 'artFetch', 'loop', 'manualRefresh', 'pubFired', 'sumLog', 'loopSeen'}
docs = []
for p in parts:
    col, f = p.split('=', 1)
    for line in open(f, encoding='utf-8'):
        d = json.loads(line)
        if col == 'config' and (d['id'] in SKIP or d['id'].startswith('vs-')): continue
        docs.append([col + '/' + d['id'], json.dumps(d['data'], ensure_ascii=False, separators=(',', ':'))])
docs.append(['config/loop', json.dumps({'sheetId': 'trial', 'formId': 'trial', 'entry': '1'})])
json.dump({'kind': 'listening-trial', 'page': page, 'docs': docs}, open(out, 'w', encoding='utf-8'), ensure_ascii=False)
print(len(docs), 'documents, page', len(page))
