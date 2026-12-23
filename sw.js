// Keeps the player page itself available offline. Audio is never cached here (the page keeps its own lined-up
// copies of segmented episodes in the 'pp-audio' cache and its saved summary recordings in 'pp-sa', both left alone).
const C = 'pp-v63', FILES = ['./', 'index.html', 'manifest.json', 'icon-192.png', 'icon-512.png'];
self.addEventListener('install', e => { e.waitUntil(caches.open(C).then(c => c.addAll(FILES))); self.skipWaiting(); });
self.addEventListener('activate', e => { e.waitUntil(caches.keys().then(ks => Promise.all(ks.filter(k => k !== C && k !== 'pp-audio' && k !== 'pp-sa').map(k => caches.delete(k))))); self.clients.claim(); });
self.addEventListener('fetch', e => {
  const u = new URL(e.request.url);
  if (e.request.method !== 'GET' || u.origin !== location.origin || u.pathname.includes('/a/')) return;   // summary audio streams straight from the site
  // Dec 19, 2026: ask GitHub every time (no-cache), so a change shows on the next open instead of up to 10 minutes later.
  e.respondWith(fetch(e.request.url, { cache: 'no-cache', credentials: 'same-origin' }).then(r => { const copy = r.clone(); caches.open(C).then(c => c.put(e.request, copy)); return r; }).catch(() => caches.match(e.request, { ignoreSearch: true })));
});
