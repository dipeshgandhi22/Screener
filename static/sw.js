const CACHE_NAME = 'stockscreener-v4.7.0';
const STATIC_ASSETS = [
  '/',
  '/static/index.html',
  '/static/styles.css',
  '/static/js/main.js',
  '/static/js/api.js',
  '/static/js/state.js',
  '/static/js/components/freshnessBadge.js',
  '/static/js/components/dataTable.js',
  '/static/js/views/convergence.js',
  '/static/js/views/systemHealth.js',
  '/static/js/views/overview.js',
  '/static/js/views/breadth.js',
  '/static/js/views/sectors.js',
  '/static/js/views/screener.js',
  '/static/js/views/deals.js',
  '/static/js/views/results.js',
  '/static/js/views/watchlist.js',
  '/static/js/views/portfolio.js',
  '/static/icon-192.png',
  '/static/icon-512.png',
  '/static/apple-touch-icon.png',
  '/static/icon.svg',
  '/static/manifest.webmanifest'
];

self.addEventListener('install', (e) => {
  self.skipWaiting();
});

self.addEventListener('activate', (e) => {
  e.waitUntil(
    caches.keys().then((keys) => {
      return Promise.all(
        keys.filter((key) => key !== CACHE_NAME).map((key) => caches.delete(key))
      );
    }).then(() => self.clients.claim())
  );
});

self.addEventListener('fetch', (e) => {
  const url = new URL(e.request.url);

  // For API endpoints, prefer fresh network response first
  if (url.pathname.startsWith('/api/')) {
    e.respondWith(
      fetch(e.request).catch(() => {
        return caches.match(e.request);
      })
    );
    return;
  }

  // For navigation and dynamic scripts/styles, always fetch from network first so code updates are immediate
  if (
    e.request.mode === 'navigate' ||
    url.pathname === '/' ||
    url.pathname.endsWith('.html') ||
    url.pathname.endsWith('.js') ||
    url.pathname.endsWith('.css')
  ) {
    e.respondWith(
      fetch(e.request)
        .then((response) => {
          if (response && response.status === 200) {
            const respClone = response.clone();
            caches.open(CACHE_NAME).then((cache) => cache.put(e.request, respClone));
          }
          return response;
        })
        .catch(() => caches.match(e.request))
    );
    return;
  }

  // For other static assets (images, fonts), try cache first, then fallback to network
  e.respondWith(
    caches.match(e.request).then((cached) => {
      if (cached) return cached;
      return fetch(e.request).then((response) => {
        if (!response || response.status !== 200 || response.type !== 'basic') {
          return response;
        }
        const respClone = response.clone();
        caches.open(CACHE_NAME).then((cache) => {
          cache.put(e.request, respClone);
        });
        return response;
      });
    })
  );
});

