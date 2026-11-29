/**
 * portfolio.js - Portfolios View Module
 * Operates on SQLite-backed user portfolios and transactions.
 */

export async function renderPortfolioView(container) {
  if (typeof window.switchView === 'function') {
    window.switchView('portfolio');
  }
}
