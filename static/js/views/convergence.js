/**
 * convergence.js - Idea Convergence Screener View
 * Displays Ranked Sector Momentum Heatmap & Stock Convergence Matrix with transparent 4-pillar breakdown.
 */

import { getIdeaConvergence } from '../api.js';
import { renderFreshnessBadge, renderMetricWithFallback } from '../components/freshnessBadge.js';
import { state } from '../state.js';

export async function renderConvergenceView(container) {
  container.innerHTML = `
    <div class="space-y-6">
      <!-- Header & Freshness Banner -->
      <div class="flex flex-col md:flex-row md:items-center justify-between gap-4 bg-slate-900/90 border border-slate-800 p-4 rounded-2xl shadow-xl">
        <div>
          <div class="flex items-center gap-3">
            <h1 class="text-xl font-bold text-slate-100 tracking-tight flex items-center gap-2">
              <span class="text-amber-400">⚡</span> Idea Convergence Screener
            </h1>
            <div id="convergenceFreshnessBadge"></div>
          </div>
          <p class="text-xs text-slate-400 mt-1">
            Multi-factor synthesis uniting <span class="text-amber-400 font-semibold">Sector Momentum</span>, 
            <span class="text-sky-400 font-semibold">Price & Delivery</span>, 
            <span class="text-purple-400 font-semibold">Smart Money Deals</span>, and 
            <span class="text-emerald-400 font-semibold">Valuation Guardrails</span> (25% each).
          </p>
        </div>

        <!-- Multi-Pillar Legend -->
        <div class="flex items-center gap-2 text-[10px] bg-slate-950 px-3 py-2 rounded-xl border border-slate-800">
          <span class="inline-flex items-center gap-1 text-amber-400"><span class="w-2 h-2 rounded bg-amber-500"></span> Sector 25%</span>
          <span class="inline-flex items-center gap-1 text-sky-400"><span class="w-2 h-2 rounded bg-sky-500"></span> Price/Vol 25%</span>
          <span class="inline-flex items-center gap-1 text-purple-400"><span class="w-2 h-2 rounded bg-purple-500"></span> Smart Money 25%</span>
          <span class="inline-flex items-center gap-1 text-emerald-400"><span class="w-2 h-2 rounded bg-emerald-500"></span> Valuation 25%</span>
        </div>
      </div>

      <!-- Filter Controls Toolbar -->
      <div class="bg-slate-900/70 border border-slate-800 p-4 rounded-2xl flex flex-wrap items-center justify-between gap-4">
        <div class="flex flex-wrap items-center gap-3 text-xs">
          <!-- Sector Dropdown -->
          <div class="flex items-center gap-1.5">
            <span class="text-slate-400 font-semibold text-[11px] uppercase">Sector:</span>
            <select id="convSectorSelect" class="bg-slate-950 text-slate-200 border border-slate-700 rounded-lg px-2.5 py-1 text-xs focus:ring-1 focus:ring-amber-500">
              <option value="all">🌐 All Standardized Sectors</option>
            </select>
          </div>

          <!-- Segment Toggle -->
          <div class="flex items-center gap-1 bg-slate-950 p-0.5 rounded-lg border border-slate-800">
            <button type="button" class="conv-seg-btn px-2.5 py-1 rounded text-xs font-semibold bg-amber-500 text-white" data-seg="">ALL</button>
            <button type="button" class="conv-seg-btn px-2.5 py-1 rounded text-xs font-medium text-slate-400 hover:text-slate-200" data-seg="MAINBOARD">Mainboard</button>
            <button type="button" class="conv-seg-btn px-2.5 py-1 rounded text-xs font-medium text-slate-400 hover:text-slate-200" data-seg="SME">SME Exchange</button>
          </div>

          <!-- Market Cap Bucket Pills -->
          <div class="flex items-center gap-1 bg-slate-950 p-0.5 rounded-lg border border-slate-800">
            <button type="button" class="conv-mcap-btn px-2.5 py-1 rounded text-xs font-semibold bg-amber-500 text-white" data-mcap="">All Caps</button>
            <button type="button" class="conv-mcap-btn px-2.5 py-1 rounded text-xs font-medium text-slate-400 hover:text-slate-200" data-mcap="LARGE">Large Cap</button>
            <button type="button" class="conv-mcap-btn px-2.5 py-1 rounded text-xs font-medium text-slate-400 hover:text-slate-200" data-mcap="MID">Mid Cap</button>
            <button type="button" class="conv-mcap-btn px-2.5 py-1 rounded text-xs font-medium text-slate-400 hover:text-slate-200" data-mcap="SMALL">Small Cap</button>
            <button type="button" class="conv-mcap-btn px-2.5 py-1 rounded text-xs font-medium text-slate-400 hover:text-slate-200" data-mcap="MICRO">Micro Cap</button>
          </div>
        </div>

        <!-- Min Score Slider -->
        <div class="flex items-center gap-2 text-xs">
          <span class="text-slate-400 font-semibold text-[11px] uppercase">Min Score:</span>
          <input type="range" id="convMinScoreSlider" min="0" max="80" step="5" value="${state.convergence.min_score}" class="w-28 accent-amber-500 cursor-pointer">
          <span id="convMinScoreVal" class="font-mono text-amber-400 font-bold text-xs w-7">${state.convergence.min_score}</span>
        </div>
      </div>

      <!-- Sector Momentum Heatmap -->
      <div>
        <div class="flex items-center justify-between mb-3">
          <h2 class="text-sm font-bold text-slate-200 uppercase tracking-wider flex items-center gap-2">
            <span>🔥</span> Sector Momentum Heatmap (Ranked by Multi-Period Participation)
          </h2>
          <span class="text-xs text-slate-400" id="convHeatmapSubtitle">Click any sector to drill into constituent convergence</span>
        </div>
        <div id="convSectorHeatmap" class="grid grid-cols-2 sm:grid-cols-3 md:grid-cols-4 lg:grid-cols-6 gap-3">
          <div class="col-span-full py-8 text-center text-slate-500 text-sm">Loading authentic sector momentum matrix...</div>
        </div>
      </div>

      <!-- Stock Convergence Matrix Table -->
      <div class="bg-slate-900/90 border border-slate-800 rounded-2xl overflow-hidden shadow-2xl">
        <div class="p-4 border-b border-slate-800 flex items-center justify-between">
          <div>
            <h3 class="text-sm font-bold text-slate-100 flex items-center gap-2">
              <span>🎯</span> Top Idea Convergence Equities
            </h3>
            <span class="text-xs text-slate-400" id="convTableCount">Computing cross-factor intersections...</span>
          </div>
          <div class="flex items-center gap-2">
            <span class="text-[10px] text-slate-500 font-mono">100% Free Public Market Data</span>
          </div>
        </div>

        <div class="overflow-x-auto">
          <table class="w-full text-left border-collapse" id="convStockTable">
            <thead>
              <tr class="bg-slate-950/80 text-slate-400 text-[10px] uppercase tracking-wider border-b border-slate-800">
                <th class="py-3 px-4 font-bold">Symbol & Company</th>
                <th class="py-3 px-3 font-bold">Sector / Segment</th>
                <th class="py-3 px-3 font-bold text-right">CMP (₹)</th>
                <th class="py-3 px-3 font-bold text-right">Mcap (Cr)</th>
                <th class="py-3 px-4 font-bold text-center">Convergence Score</th>
                <th class="py-3 px-4 font-bold">Pillar Breakdown (25% each)</th>
                <th class="py-3 px-4 font-bold text-right">Underlying Metrics</th>
                <th class="py-3 px-3 font-bold text-center">Filing</th>
              </tr>
            </thead>
            <tbody id="convStockTableBody" class="divide-y divide-slate-800/60 text-xs">
              <tr><td colspan="8" class="py-12 text-center text-slate-500 text-sm">Loading convergence data...</td></tr>
            </tbody>
          </table>
        </div>
      </div>
    </div>
  `;

  // Attach event handlers
  setupConvergenceEvents(container);

  // Initial load
  await loadAndRenderConvergenceData();
}

function setupConvergenceEvents(container) {
  const sectorSelect = container.querySelector('#convSectorSelect');
  const slider = container.querySelector('#convMinScoreSlider');
  const sliderVal = container.querySelector('#convMinScoreVal');

  sectorSelect.addEventListener('change', (e) => {
    state.convergence.sector = e.target.value;
    loadAndRenderConvergenceData();
  });

  slider.addEventListener('input', (e) => {
    sliderVal.textContent = e.target.value;
  });
  slider.addEventListener('change', (e) => {
    state.convergence.min_score = parseFloat(e.target.value);
    loadAndRenderConvergenceData();
  });

  // Segment pills
  container.querySelectorAll('.conv-seg-btn').forEach(btn => {
    btn.addEventListener('click', (e) => {
      container.querySelectorAll('.conv-seg-btn').forEach(b => {
        b.className = 'conv-seg-btn px-2.5 py-1 rounded text-xs font-medium text-slate-400 hover:text-slate-200';
      });
      btn.className = 'conv-seg-btn px-2.5 py-1 rounded text-xs font-semibold bg-amber-500 text-white';
      state.convergence.segment = btn.dataset.seg;
      loadAndRenderConvergenceData();
    });
  });

  // Mcap pills
  container.querySelectorAll('.conv-mcap-btn').forEach(btn => {
    btn.addEventListener('click', (e) => {
      container.querySelectorAll('.conv-mcap-btn').forEach(b => {
        b.className = 'conv-mcap-btn px-2.5 py-1 rounded text-xs font-medium text-slate-400 hover:text-slate-200';
      });
      btn.className = 'conv-mcap-btn px-2.5 py-1 rounded text-xs font-semibold bg-amber-500 text-white';
      state.convergence.mcap_bucket = btn.dataset.mcap;
      loadAndRenderConvergenceData();
    });
  });
}

async function loadAndRenderConvergenceData() {
  const badgeContainer = document.getElementById('convergenceFreshnessBadge');
  const heatmapContainer = document.getElementById('convSectorHeatmap');
  const tableBody = document.getElementById('convStockTableBody');
  const countLabel = document.getElementById('convTableCount');
  const sectorSelect = document.getElementById('convSectorSelect');

  const res = await getIdeaConvergence({
    sector: state.convergence.sector !== 'all' ? state.convergence.sector : '',
    segment: state.convergence.segment,
    mcap_bucket: state.convergence.mcap_bucket,
    min_score: state.convergence.min_score
  });

  const data = res.data || {};
  const meta = res.meta || {};

  // 1. Render Freshness Badge
  if (badgeContainer) {
    badgeContainer.innerHTML = renderFreshnessBadge(meta);
  }

  // 2. Populate Sector Dropdown if empty
  if (sectorSelect && sectorSelect.options.length <= 1 && data.sector_heatmap) {
    data.sector_heatmap.forEach(sec => {
      const opt = document.createElement('option');
      opt.value = sec.sector;
      opt.textContent = `${sec.sector} (${sec.stock_count})`;
      sectorSelect.appendChild(opt);
    });
    if (state.convergence.sector !== 'all') {
      sectorSelect.value = state.convergence.sector;
    }
  }

  // 3. Render Sector Heatmap Cards
  if (heatmapContainer && data.sector_heatmap) {
    heatmapContainer.innerHTML = data.sector_heatmap.map(sec => {
      const isSelected = state.convergence.sector === sec.sector;
      const hasScore = sec.score !== null && sec.score !== undefined;
      const scoreColor = !hasScore ? 'text-slate-500' : (sec.score >= 18 ? 'text-emerald-400' : (sec.score >= 12 ? 'text-sky-400' : 'text-amber-400'));
      const borderColor = isSelected ? 'border-amber-400 bg-amber-950/20 shadow-md ring-1 ring-amber-400' : 'border-slate-800 bg-slate-900/80 hover:border-slate-700';

      return `
        <div class="p-3 rounded-xl border ${borderColor} cursor-pointer transition-all flex flex-col justify-between"
             onclick="window.selectConvergenceSector('${sec.sector}')">
          <div>
            <div class="flex items-center justify-between text-xs font-bold text-slate-200">
              <span class="truncate" title="${sec.sector}">${sec.sector}</span>
              <span class="${scoreColor} font-mono">${hasScore ? sec.score : 'N/A'}</span>
            </div>
            <div class="mt-2 text-[10px] text-slate-400 space-y-0.5">
              <div class="flex justify-between">
                <span>Breadth (>50D):</span>
                <span class="font-mono text-slate-200 font-semibold">${sec.breadth_pct !== null && sec.breadth_pct !== undefined ? `${sec.breadth_pct}%` : 'N/A'}</span>
              </div>
              <div class="flex justify-between">
                <span>Wilder RSI:</span>
                <span class="font-mono text-slate-200">${sec.avg_rsi !== null && sec.avg_rsi !== undefined ? sec.avg_rsi : 'N/A'}</span>
              </div>
            </div>
          </div>
          <div class="mt-2 pt-2 border-t border-slate-800/80 flex items-center justify-between text-[9px] text-slate-500">
            <span>${sec.stock_count} Stocks</span>
            <span class="text-amber-400/80 hover:underline">Filter →</span>
          </div>
        </div>
      `;
    }).join('');
  }

  // 4. Render Stocks Table
  if (tableBody) {
    const stocks = data.stocks || [];
    if (countLabel) {
      countLabel.textContent = `Showing ${stocks.length} of ${data.total_count || stocks.length} converging equities (Min Score: ${state.convergence.min_score})`;
    }

    if (stocks.length === 0) {
      tableBody.innerHTML = `
        <tr>
          <td colspan="8" class="py-12 text-center text-slate-500 text-sm">
            No stocks meet the convergence score threshold (≥ ${state.convergence.min_score}). Try lowering the slider or choosing "All Standardized Sectors".
          </td>
        </tr>
      `;
      return;
    }

    tableBody.innerHTML = stocks.map(stock => {
      const p = stock.pillar_scores || {};
      const u = stock.underlying_metrics || {};
      const cov = stock.coverage || {};
      const score = stock.total_score;
      const hasTotal = score !== null && score !== undefined;

      let scoreBadge = 'bg-slate-900 text-slate-400 border-slate-700';
      if (hasTotal) {
        scoreBadge = 'bg-emerald-950 text-emerald-400 border-emerald-800';
        if (score < 50) scoreBadge = 'bg-amber-950 text-amber-400 border-amber-800';
        if (score < 40) scoreBadge = 'bg-rose-950 text-rose-400 border-rose-800';
      }
      const fmtPillar = (val) => (val !== null && val !== undefined ? `${val.toFixed(1)}/25` : 'N/A');
      const pctPillar = (val) => (val !== null && val !== undefined ? Math.min(100, (val / 25) * 100) : 0);

      const segBadge = stock.segment === 'SME'
        ? '<span class="px-1.5 py-0.5 rounded text-[9px] font-bold bg-purple-950 text-purple-400 border border-purple-800">SME</span>'
        : '<span class="px-1.5 py-0.5 rounded text-[9px] font-semibold bg-slate-800 text-slate-300">EQ</span>';

      return `
        <tr class="hover:bg-slate-800/40 transition-colors">
          <!-- Symbol & Name -->
          <td class="py-3 px-4">
            <div class="flex items-center gap-2">
              <span class="font-mono font-bold text-slate-100 text-sm hover:text-amber-400 cursor-pointer"
                    onclick="if(window.openStockDrawer) window.openStockDrawer('${stock.symbol}')">
                ${stock.symbol}
              </span>
              ${segBadge}
            </div>
            <div class="text-[11px] text-slate-400 truncate max-w-[180px]">${stock.name}</div>
          </td>

          <!-- Sector / Segment -->
          <td class="py-3 px-3">
            <div class="text-xs text-slate-300 font-medium">${stock.sector}</div>
            <div class="text-[10px] text-slate-500">${stock.industry || '-'}</div>
          </td>

          <!-- CMP -->
          <td class="py-3 px-3 text-right font-mono font-semibold text-slate-200">
            ${renderMetricWithFallback(stock.cmp, '', u.filing_url)}
          </td>

          <!-- Mcap -->
          <td class="py-3 px-3 text-right font-mono text-slate-300">
            ${renderMetricWithFallback(stock.mcap_cr ? Math.round(stock.mcap_cr).toLocaleString('en-IN') : null, ' Cr', u.filing_url)}
          </td>

          <!-- Total Convergence Score -->
          <td class="py-3 px-4 text-center">
            <span class="inline-flex items-center px-2.5 py-1 rounded-lg text-xs font-mono font-bold border ${scoreBadge}">
              ${hasTotal ? `${score.toFixed(1)} / 100` : 'Insufficient Data'}
            </span>
            ${cov.pillars_total ? `<div class="text-[9px] text-slate-500 mt-1 font-mono">Cov: ${cov.pillars_available}/${cov.pillars_total} pillars</div>` : ''}
          </td>

          <!-- Pillar Breakdown (4 bars) -->
          <td class="py-3 px-4 min-w-[200px]">
            <div class="space-y-1 text-[10px]">
              <div class="flex items-center justify-between text-slate-400">
                <span class="flex items-center gap-1"><span class="w-1.5 h-1.5 rounded-full bg-amber-400"></span>Sector:</span>
                <span class="font-mono text-slate-200">${fmtPillar(p.sector_momentum)}</span>
              </div>
              <div class="w-full bg-slate-950 rounded-full h-1 overflow-hidden">
                <div class="bg-amber-400 h-1 rounded-full" style="width: ${pctPillar(p.sector_momentum)}%"></div>
              </div>

              <div class="flex items-center justify-between text-slate-400">
                <span class="flex items-center gap-1"><span class="w-1.5 h-1.5 rounded-full bg-sky-400"></span>Price/Vol:</span>
                <span class="font-mono text-slate-200">${fmtPillar(p.price_delivery)}</span>
              </div>
              <div class="w-full bg-slate-950 rounded-full h-1 overflow-hidden">
                <div class="bg-sky-400 h-1 rounded-full" style="width: ${pctPillar(p.price_delivery)}%"></div>
              </div>

              <div class="flex items-center justify-between text-slate-400">
                <span class="flex items-center gap-1"><span class="w-1.5 h-1.5 rounded-full bg-purple-400"></span>Smart Money:</span>
                <span class="font-mono text-slate-200">${fmtPillar(p.smart_money)}</span>
              </div>
              <div class="w-full bg-slate-950 rounded-full h-1 overflow-hidden">
                <div class="bg-purple-400 h-1 rounded-full" style="width: ${pctPillar(p.smart_money)}%"></div>
              </div>

              <div class="flex items-center justify-between text-slate-400">
                <span class="flex items-center gap-1"><span class="w-1.5 h-1.5 rounded-full bg-emerald-400"></span>Valuation:</span>
                <span class="font-mono text-slate-200">${fmtPillar(p.valuation)}</span>
              </div>
              <div class="w-full bg-slate-950 rounded-full h-1 overflow-hidden">
                <div class="bg-emerald-400 h-1 rounded-full" style="width: ${pctPillar(p.valuation)}%"></div>
              </div>
            </div>
          </td>

          <!-- Underlying Metrics -->
          <td class="py-3 px-4 text-right text-[11px] font-mono text-slate-300">
            <div>RSI: <span class="font-bold ${u.rsi_14 >= 55 && u.rsi_14 <= 70 ? 'text-emerald-400' : 'text-slate-300'}">${u.rsi_14 || '-'}</span></div>
            <div>Deals (30D): <span class="${u.net_deal_cr_30d > 0 ? 'text-emerald-400' : (u.net_deal_cr_30d < 0 ? 'text-rose-400' : 'text-slate-500')}">${u.net_deal_cr_30d > 0 ? '+' : ''}${u.net_deal_cr_30d || 0} Cr</span></div>
            <div>P/E: <span>${renderMetricWithFallback(u.pe, '', u.filing_url)}</span> <span class="text-[9px] text-slate-500">(Med: ${u.industry_pe_median})</span></div>
          </td>

          <!-- Exchange Filing Link -->
          <td class="py-3 px-3 text-center">
            <a href="${u.filing_url}" target="_blank" rel="noopener noreferrer"
               class="inline-flex items-center justify-center p-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 text-slate-300 hover:text-amber-400 transition-colors"
               title="Open official exchange filing & quote page">
              <svg class="w-4 h-4" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                <path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M10 6H6a2 2 0 00-2 2v10a2 2 0 002 2h10a2 2 0 002-2v-4M14 4h6m0 0v6m0-6L10 14" />
              </svg>
            </a>
          </td>
        </tr>
      `;
    }).join('');
  }
}

// Global click helper for sector heatmap cards
window.selectConvergenceSector = function (sectorName) {
  state.convergence.sector = (state.convergence.sector === sectorName) ? 'all' : sectorName;
  const select = document.getElementById('convSectorSelect');
  if (select) select.value = state.convergence.sector;
  loadAndRenderConvergenceData();
};
