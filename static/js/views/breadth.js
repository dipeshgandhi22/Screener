/**
 * breadth.js - Market Breadth Module
 */

export async function renderBreadthView(container) {
  if (typeof window.switchView === 'function') {
    window.switchView('breadth');
  }
}
