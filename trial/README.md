# Private trial of the merged player and queue

A Cloudflare Worker (`listening-trial`) that serves the player with To Sort and Playlist to a signed-in visitor.

- **Deploys:** Cloudflare Workers Builds, on every push to `claude/project-thread-5mvh79`, with root directory `trial`.
- **Sign-in:** Cloudflare Access on all traffic. Without it, `worker.js` answers 403 to everything.
- **Data:** a copy in the D1 database `listening-trial` (`schema.sql`), loaded on `/setup` from a file made by `pack.py`. That file is private: never commit it.
- **No static assets:** a Worker with assets does not receive `ctx.access`, which the sign-in check needs.
- **Play:** `play.txt` is added to the player so a Play link from the queue starts in place, with one press.
- **Audio:** `/a/*` is passed through from the current player's site.
