/**
 * universeToggle.js - Shared Universe Scope Filter Component
 * Allows switching between:
 * - ALL_NSE_EQ: Active Mainboard Equities (Default)
 * - ALL_NSE_PLUS_SME: Mainboard + SME Equities
 * - LIQUID_1CR: 20-Day Average Turnover >= ₹1 Crore
 * - NIFTY_500: Nifty 500 Benchmark Universe
 */

import { appState } from '../state.js';

export const UNIVERSE_OPTIONS = [
  { id: 'ALL_NSE_EQ', label: 'All NSE Mainboard', badge: '~2,100' },
  { id: 'ALL_NSE_PLUS_SME', label: 'All NSE + SME', badge: '~2,600+' },
  { id: 'LIQUID_1CR', label: 'Liquid ≥ ₹1 Cr', badge: 'Turnover' },
  { id: 'NIFTY_500', label: 'NIFTY 500', badge: '500' }
];

export function renderUniverseToggle(container, onChangeCallback) {
  if (!container) return;

  const current = appState.activeUniverse || 'ALL_NSE_EQ';

  const html = `
    <div class="inline-flex items-center gap-1 p-1 bg-slate-100 dark:bg-slate-800/80 rounded-xl border border-slate-200 dark:border-slate-700/80 text-xs shadow-inner">
      <span class="text-[10px] font-bold text-slate-400 dark:text-slate-400 uppercase tracking-wider px-2 hidden sm:inline">Universe:</span>
      ${UNIVERSE_OPTIONS.map(opt => `
        <button 
          type="button"
          data-universe="${opt.id}"
          class="universe-btn px-2.5 py-1 rounded-lg font-semibold transition-all flex items-center gap-1.5 ${
            opt.id === current 
              ? 'bg-blue-600 text-white shadow-sm ring-1 ring-blue-500' 
              : 'text-slate-600 dark:text-slate-300 hover:bg-white/60 dark:hover:bg-slate-700/60'
          }"
        >
          <span>${opt.label}</span>
          <span class="text-[9px] font-mono opacity-80 px-1 py-0.2 rounded bg-black/10 dark:bg-white/10">${opt.badge}</span>
        </button>
      `).join('')}
    </div>
  `;

  container.innerHTML = html;

  container.querySelectorAll('.universe-btn').forEach(btn => {
    btn.addEventListener('click', () => {
      const u = btn.dataset.universe;
      if (u === appState.activeUniverse) return;
      appState.activeUniverse = u;
      renderUniverseToggle(container, onChangeCallback);
      if (typeof onChangeCallback === 'function') {
        onChangeCallback(u);
      }
    });
  });
}
