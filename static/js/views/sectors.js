/**
 * sectors.js - Sector 40W Breadth & RSI Radar View Module
 */

export async function renderSectorsView(container) {
  if (typeof window.switchView === 'function') {
    window.switchView('sectorEmaBreadth');
  }
}
