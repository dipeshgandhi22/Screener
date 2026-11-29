/**
 * watchlist.js - Watchlists View Module
 * Operates on SQLite-backed watchlists and renders freshness indicators.
 */

export async function renderWatchlistView(container) {
  if (typeof window.switchView === 'function') {
    window.switchView('watchlist');
  }
}
