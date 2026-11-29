/**
 * deals.js - Bulk & Block Deals View Module
 */

export async function renderDealsView(container) {
  if (typeof window.switchView === 'function') {
    window.switchView('deals');
  }
}
