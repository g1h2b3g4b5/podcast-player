# Private trial of the merged player and queue

A Cloudflare Worker (`listening-trial`) that serves the player and the whole queue to a signed-in visitor.

- **Deploys:** Cloudflare Workers Builds, on every push to `claude/project-thread-5mvh79`, with root directory `trial`.
- **Sign-in:** Cloudflare Access on all traffic. Without it, `worker.js` answers 403 to everything.
- **Data:** a copy in the D1 database `listening-trial` (`schema.sql`), loaded on `/setup` from a file made by `pack.py`. That file is private: never commit it.
- **No static assets:** a Worker with assets does not receive `ctx.access`, which the sign-in check needs.
- **Play:** `play.txt` is added to the player so a Play link from the queue starts in place, with one press.
- **Audio:** `/a/*` is passed through from the current player's site.
- **Queue files:** the search lists, Fun Watch videos and artwork are in the KV namespace `listening-files`, JSON already gzipped, loaded on `/setup` with the rest.
- **Tasks:** `/api/fire` starts a scheduled task only if it is listed in `TASKS` in `worker.js` and its key is saved as a Worker secret (`KEY_SUMMARY`, `KEY_PUBLISH`, `KEY_VIDEOS`, `KEY_ARTICLES`). Without keys, Refresh and the summary buttons only say so.
- **Background jobs:** `/api/job/*` lets the cloud tasks and the Old Mac read and save documents, upload queue files and start tasks. They use `tools/lqdb.py` and pass the sign-in with a Cloudflare Access service token (a Service Auth policy on the existing Access application).
- **Send to email:** the player's `em-` rows are passed on to the Google Form named in the private document `config/mailform`. Without that document the button opens a mail draft.
