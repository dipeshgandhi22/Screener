/**
 * screener.js - Curated Scanners & PEAD Terminal View Module
 */

export async function renderScreenerView(container) {
  if (typeof window.switchView === 'function') {
    window.switchView('scanners');
  }
}
