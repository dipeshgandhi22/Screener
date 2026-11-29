/**
 * results.js - All-Universe Quarterly Results & Financial Disclosures Module
 * Serves all listed companies reporting in the current quarter from quarterly_results LEFT JOIN technical_snapshot
 * Features:
 * - Inline CMP & % Change beside stock name: e.g. TRENT ₹3,256.10 (+0.96%)
 * - Pagination (50 per page) with total disclosures count
 * - Multi-axis filters (Quarter, Sector, Search, Min Sales YoY, Min PAT YoY, Sorting)
 * - Shared Universe Scope (ALL_NSE_EQ, ALL_NSE_PLUS_SME, LIQUID_1CR, NIFTY_500)
 * - Lazy batch quote refresh (POST /api/quotes/batch) for active page symbols
 */

import { fetchApi } from '../api.js';
import { appState } from '../state.js';
import { renderUniverseToggle } from '../components/universeToggle.js';
import { renderFreshnessBadge } from '../components/freshnessBadge.js';

let _currentFilters = {
  quarter: '',
  sector: '',
  search: '',
  minSalesYoY: null,
  minPatYoY: null,
  sortBy: 'filing_date',
  sortOrder: 'desc',
  page: 1,
  pageSize: 50
};

let _lastDisclosuresData = null;

export async function renderResultsView(container) {
  if (!container) return;

  container.innerHTML = `
    <div class="space-y-4 max-w-7xl mx-auto px-2 sm:px-4 py-4 animate-fade-in">
      <!-- Header Bar -->
      <div class="flex flex-col md:flex-row md:items-center justify-between gap-3 bg-white dark:bg-slate-900 p-4 rounded-2xl border border-slate-200 dark:border-slate-800 shadow-sm">
        <div>
          <div class="flex items-center gap-2">
            <span class="w-2.5 h-2.5 rounded-full bg-emerald-500 animate-pulse"></span>
            <h2 class="text-lg font-black text-slate-900 dark:text-white tracking-tight">Quarterly Results Disclosures</h2>
            <span id="resultsFreshnessMount"></span>
          </div>
          <p class="text-xs text-slate-500 dark:text-slate-400 mt-0.5">
            100% official exchange-filed financial disclosures across the entire listed NSE universe.
          </p>
        </div>
        <div id="resultsUniverseToggleMount"></div>
      </div>

      <!-- Filters & Search Toolbar -->
      <div class="bg-white dark:bg-slate-900 p-3.5 rounded-2xl border border-slate-200 dark:border-slate-800 shadow-sm flex flex-col sm:flex-row flex-wrap items-center justify-between gap-2.5 text-xs">
        <div class="flex flex-wrap items-center gap-2 w-full sm:w-auto">
          <!-- Search Input -->
          <div class="relative min-w-[200px] flex-1 sm:flex-none">
            <span class="absolute inset-y-0 left-2.5 flex items-center text-slate-400">🔍</span>
            <input 
              type="text" 
              id="qrSearchInput" 
              placeholder="Search symbol or company..." 
              value="${_currentFilters.search}"
              class="w-full pl-8 pr-3 py-1.5 rounded-xl border border-slate-200 dark:border-slate-700 bg-slate-50 dark:bg-slate-800 text-slate-900 dark:text-white text-xs focus:ring-2 focus:ring-blue-500 outline-none"
            />
          </div>

          <!-- Quarter & Period Selector -->
          <select id="qrQuarterSelect" class="py-1.5 px-2.5 rounded-xl border border-slate-200 dark:border-slate-700 bg-slate-50 dark:bg-slate-800 text-slate-900 dark:text-white font-medium outline-none">
            <option value="">All Reporting Periods</option>
            <option value="Q2 FY27" ${_currentFilters.quarter === 'Q2 FY27' ? 'selected' : ''}>Q2 FY27 (Quarterly - 3M)</option>
            <option value="H1 FY27" ${_currentFilters.quarter === 'H1 FY27' ? 'selected' : ''}>H1 FY27 (Half-Yearly - 6M)</option>
            <option value="Q1 FY27" ${_currentFilters.quarter === 'Q1 FY27' ? 'selected' : ''}>Q1 FY27 (Quarterly - 3M)</option>
            <option value="Q4 FY26" ${_currentFilters.quarter === 'Q4 FY26' ? 'selected' : ''}>Q4 FY26 (Quarterly - 3M)</option>
          </select>

          <!-- Sector Filter -->
          <select id="qrSectorSelect" class="py-1.5 px-2.5 rounded-xl border border-slate-200 dark:border-slate-700 bg-slate-50 dark:bg-slate-800 text-slate-900 dark:text-white font-medium outline-none">
            <option value="">All Sectors</option>
            <option value="Financial Services">Financial Services</option>
            <option value="Information Technology">Information Technology</option>
            <option value="Healthcare">Healthcare & Pharma</option>
            <option value="Automobile and Auto Components">Automobile</option>
            <option value="Fast Moving Consumer Goods">Consumer & FMCG</option>
            <option value="Capital Goods">Capital Goods</option>
            <option value="Metals & Mining">Metals & Mining</option>
            <option value="Power">Power & Utilities</option>
            <option value="Chemicals">Chemicals</option>
            <option value="Textiles">Textiles</option>
          </select>

          <!-- YoY Growth Quick Filters -->
          <div class="flex items-center gap-1 bg-slate-100 dark:bg-slate-800 p-1 rounded-xl">
            <button id="qrFilterPat20" class="px-2 py-0.5 rounded-lg text-[11px] font-bold ${_currentFilters.minPatYoY === 20 ? 'bg-emerald-600 text-white' : 'text-slate-600 dark:text-slate-300 hover:bg-white/60 dark:hover:bg-slate-700'}">PAT &gt; 20%</button>
            <button id="qrFilterSales15" class="px-2 py-0.5 rounded-lg text-[11px] font-bold ${_currentFilters.minSalesYoY === 15 ? 'bg-blue-600 text-white' : 'text-slate-600 dark:text-slate-300 hover:bg-white/60 dark:hover:bg-slate-700'}">Sales &gt; 15%</button>
            <button id="qrFilterReset" class="px-2 py-0.5 rounded-lg text-[11px] font-medium text-slate-400 hover:text-rose-500">Reset</button>
          </div>
        </div>

        <!-- Sort Control -->
        <div class="flex items-center gap-1.5 w-full sm:w-auto justify-end">
          <span class="text-slate-400 font-medium">Sort:</span>
          <select id="qrSortSelect" class="py-1 px-2 rounded-xl border border-slate-200 dark:border-slate-700 bg-slate-50 dark:bg-slate-800 text-slate-900 dark:text-white font-semibold outline-none">
            <option value="filing_date">Filing Date (Latest)</option>
            <option value="pat_yoy">PAT YoY Growth %</option>
            <option value="revenue_yoy">Revenue YoY Growth %</option>
            <option value="revenue">Revenue (₹ Cr)</option>
            <option value="pat">Net Profit (₹ Cr)</option>
            <option value="symbol">Symbol (A-Z)</option>
          </select>
        </div>
      </div>

      <!-- Main Disclosures Table Container -->
      <div id="resultsTableMount" class="bg-white dark:bg-slate-900 rounded-2xl border border-slate-200 dark:border-slate-800 shadow-sm overflow-hidden min-h-[350px]">
        <div class="p-8 text-center text-slate-400">Loading quarterly disclosures...</div>
      </div>

      <!-- Pagination Toolbar -->
      <div id="resultsPaginationMount" class="flex items-center justify-between p-3 bg-white dark:bg-slate-900 rounded-2xl border border-slate-200 dark:border-slate-800 shadow-sm text-xs">
      </div>
    </div>
  `;

  // Mount Universe Toggle
  const uMount = container.querySelector('#resultsUniverseToggleMount');
  renderUniverseToggle(uMount, (newUniverse) => {
    _currentFilters.page = 1;
    loadDisclosuresData(container);
  });

  // Setup Event Handlers
  const searchInput = container.querySelector('#qrSearchInput');
  let debounceTimer;
  searchInput.addEventListener('input', (e) => {
    clearTimeout(debounceTimer);
    debounceTimer = setTimeout(() => {
      _currentFilters.search = e.target.value.trim();
      _currentFilters.page = 1;
      loadDisclosuresData(container);
    }, 300);
  });

  const quarterSelect = container.querySelector('#qrQuarterSelect');
  quarterSelect.addEventListener('change', (e) => {
    _currentFilters.quarter = e.target.value;
    _currentFilters.page = 1;
    loadDisclosuresData(container);
  });

  const sectorSelect = container.querySelector('#qrSectorSelect');
  sectorSelect.addEventListener('change', (e) => {
    _currentFilters.sector = e.target.value;
    _currentFilters.page = 1;
    loadDisclosuresData(container);
  });

  const sortSelect = container.querySelector('#qrSortSelect');
  sortSelect.value = _currentFilters.sortBy;
  sortSelect.addEventListener('change', (e) => {
    _currentFilters.sortBy = e.target.value;
    _currentFilters.page = 1;
    loadDisclosuresData(container);
  });

  const btnPat20 = container.querySelector('#qrFilterPat20');
  btnPat20.addEventListener('click', () => {
    _currentFilters.minPatYoY = _currentFilters.minPatYoY === 20 ? null : 20;
    _currentFilters.page = 1;
    renderResultsView(container);
  });

  const btnSales15 = container.querySelector('#qrFilterSales15');
  btnSales15.addEventListener('click', () => {
    _currentFilters.minSalesYoY = _currentFilters.minSalesYoY === 15 ? null : 15;
    _currentFilters.page = 1;
    renderResultsView(container);
  });

  const btnReset = container.querySelector('#qrFilterReset');
  btnReset.addEventListener('click', () => {
    _currentFilters.search = '';
    _currentFilters.quarter = '';
    _currentFilters.sector = '';
    _currentFilters.minPatYoY = null;
    _currentFilters.minSalesYoY = null;
    _currentFilters.sortBy = 'filing_date';
    _currentFilters.page = 1;
    renderResultsView(container);
  });

  await loadDisclosuresData(container);
}

async function loadDisclosuresData(container) {
  const tableMount = container.querySelector('#resultsTableMount');
  const pagMount = container.querySelector('#resultsPaginationMount');
  const freshnessMount = container.querySelector('#resultsFreshnessMount');

  try {
    const params = new URLSearchParams({
      page: _currentFilters.page,
      page_size: _currentFilters.pageSize,
      universe: appState.activeUniverse || 'ALL_NSE_EQ',
      sort_by: _currentFilters.sortBy,
      sort_order: _currentFilters.sortOrder
    });

    if (_currentFilters.quarter) params.append('quarter', _currentFilters.quarter);
    if (_currentFilters.sector) params.append('sector', _currentFilters.sector);
    if (_currentFilters.search) params.append('search', _currentFilters.search);
    if (_currentFilters.minSalesYoY !== null) params.append('min_sales_yoy', _currentFilters.minSalesYoY);
    if (_currentFilters.minPatYoY !== null) params.append('min_pat_yoy', _currentFilters.minPatYoY);

    const res = await fetchApi(`/api/results/disclosures?${params.toString()}`);
    const items = res.data || [];
    const meta = res.meta || {};
    _lastDisclosuresData = { items, meta };

    if (freshnessMount) {
      renderFreshnessBadge(freshnessMount, {
        asOf: meta.as_of,
        source: 'quarterly_results',
        stale: false
      });
    }

    renderDisclosuresTable(tableMount, items);
    renderPagination(pagMount, meta, container);

    // Trigger lazy batch quote enhancement for any rows missing CMP
    refreshMissingQuotes(container, items);

  } catch (err) {
    tableMount.innerHTML = `
      <div class="p-8 text-center text-rose-500 font-semibold">
        Error loading quarterly disclosures: ${err.message}
      </div>
    `;
  }
}

function renderDisclosuresTable(mount, items) {
  if (!items || items.length === 0) {
    mount.innerHTML = `
      <div class="p-12 text-center text-slate-400">
        <p class="text-sm font-semibold text-slate-600 dark:text-slate-300">No disclosures matching active filters.</p>
        <p class="text-xs mt-1">Try resetting search or adjusting minimum growth filters.</p>
      </div>
    `;
    return;
  }

  mount.innerHTML = `
    <div class="overflow-x-auto no-scrollbar">
      <table class="w-full text-left border-collapse">
        <thead>
          <tr class="bg-slate-50 dark:bg-slate-800/60 border-b border-slate-200 dark:border-slate-800 text-[11px] font-bold text-slate-500 dark:text-slate-400 uppercase tracking-wider">
            <th class="py-3 px-3.5">Company &amp; Stock</th>
            <th class="py-3 px-3">Quarter</th>
            <th class="py-3 px-3 text-right">Revenue (₹ Cr)</th>
            <th class="py-3 px-3 text-right">YoY Sales</th>
            <th class="py-3 px-3 text-right">PAT (₹ Cr)</th>
            <th class="py-3 px-3 text-right">YoY PAT</th>
            <th class="py-3 px-3 text-right">EPS (₹)</th>
            <th class="py-3 px-3">Filing Date</th>
            <th class="py-3 px-3 text-right">Since Result</th>
            <th class="py-3 px-3 text-center">Filing PDF</th>
          </tr>
        </thead>
        <tbody class="divide-y divide-slate-100 dark:divide-slate-800/80 text-xs font-mono">
          ${items.map(item => {
            const sym = item.symbol;
            const comp = item.company_name || sym;
            const rev = item.revenue_cr !== null ? item.revenue_cr.toLocaleString('en-IN', { maximumFractionDigits: 1 }) : 'N/A';
            const pat = item.pat_cr !== null ? item.pat_cr.toLocaleString('en-IN', { maximumFractionDigits: 1 }) : 'N/A';
            const eps = item.eps !== null ? item.eps.toFixed(2) : '-';
            const revYoY = item.revenue_yoy_pct !== null ? item.revenue_yoy_pct : null;
            const patYoY = item.pat_yoy_pct !== null ? item.pat_yoy_pct : null;
            const fDate = (item.filing_date || '').split(' ')[0] || '-';
            const fileUrl = item.filing_url || `https://www.nseindia.com/companies-listing/corporate-filings-financial-results?symbol=${sym}`;

            const revBadge = revYoY !== null 
              ? `<span class="px-1.5 py-0.5 rounded text-[10px] font-bold ${revYoY >= 0 ? 'bg-emerald-50 dark:bg-emerald-950/60 text-emerald-600 dark:text-emerald-400' : 'bg-rose-50 dark:bg-rose-950/60 text-rose-600 dark:text-rose-400'}">${revYoY >= 0 ? '+' : ''}${revYoY.toFixed(1)}%</span>` 
              : '<span class="text-slate-400 text-[10px]">N/A</span>';

            const patBadge = patYoY !== null 
              ? `<span class="px-1.5 py-0.5 rounded text-[10px] font-bold ${patYoY >= 0 ? 'bg-emerald-50 dark:bg-emerald-950/60 text-emerald-600 dark:text-emerald-400' : 'bg-rose-50 dark:bg-rose-950/60 text-rose-600 dark:text-rose-400'}">${patYoY >= 0 ? '+' : ''}${patYoY.toFixed(1)}%</span>` 
              : '<span class="text-slate-400 text-[10px]">N/A</span>';

            const isH1 = (item.quarter_label || '').includes('H1') || Boolean(item.is_half_yearly);
            const quarterBadge = isH1
              ? `<span class="px-2 py-0.5 rounded-md bg-amber-100 text-amber-800 dark:bg-amber-950/70 dark:text-amber-200 border border-amber-300 dark:border-amber-700 text-[11px] font-bold">H1 (6M)</span>`
              : `<span class="px-2 py-0.5 rounded-md bg-blue-50 text-blue-700 dark:bg-blue-950/60 dark:text-blue-300 border border-blue-200 dark:border-blue-800 text-[11px] font-semibold">${item.quarter_label}</span>`;

            const sincePct = item.since_announce_pct !== null && item.since_announce_pct !== undefined ? Number(item.since_announce_pct) : null;
            const sinceHtml = sincePct !== null
              ? `<div class="flex flex-col items-end">
                   <span class="px-1.5 py-0.5 rounded text-[10px] font-bold ${sincePct >= 0 ? 'bg-emerald-50 dark:bg-emerald-950/60 text-emerald-600 dark:text-emerald-400' : 'bg-rose-50 dark:bg-rose-950/60 text-rose-600 dark:text-rose-400'}">${sincePct >= 0 ? '+' : ''}${sincePct.toFixed(2)}%</span>
                   ${item.price_announce ? `<span class="text-[9px] text-slate-400 mt-0.5">vs ₹${Number(item.price_announce).toLocaleString('en-IN', { maximumFractionDigits: 1 })}</span>` : ''}
                 </div>`
              : '<span class="text-slate-400 text-[10px]">-</span>';

            return `
              <tr class="hover:bg-slate-50/80 dark:hover:bg-slate-800/40 transition-colors" data-symbol="${sym}">
                <td class="py-2.5 px-3.5">
                  <div class="flex flex-col">
                    <div class="flex items-center gap-1.5">
                      <span class="font-sans font-bold text-slate-900 dark:text-white">${sym}</span>
                      <span class="stock-quote-inline text-[11px] font-semibold text-slate-500 dark:text-slate-400" id="quote_${sym}">
                        ${item.cmp ? `₹${item.cmp.toLocaleString('en-IN', { maximumFractionDigits: 2 })} <span class="${item.day_pct >= 0 ? 'text-emerald-600 dark:text-emerald-400' : 'text-rose-600 dark:text-rose-400'}">(${item.day_pct >= 0 ? '+' : ''}${item.day_pct.toFixed(2)}%)</span>` : ''}
                      </span>
                    </div>
                    <span class="font-sans text-[11px] text-slate-400 truncate max-w-[200px]" title="${comp}">${comp}</span>
                  </div>
                </td>
                <td class="py-2.5 px-3 font-sans font-semibold">
                  ${quarterBadge}
                </td>
                <td class="py-2.5 px-3 text-right font-semibold text-slate-900 dark:text-white">${rev}</td>
                <td class="py-2.5 px-3 text-right font-sans">${revBadge}</td>
                <td class="py-2.5 px-3 text-right font-semibold text-slate-900 dark:text-white">${pat}</td>
                <td class="py-2.5 px-3 text-right font-sans">${patBadge}</td>
                <td class="py-2.5 px-3 text-right text-slate-700 dark:text-slate-300">${eps}</td>
                <td class="py-2.5 px-3 font-sans text-[11px] text-slate-500 dark:text-slate-400">${fDate}</td>
                <td class="py-2.5 px-3 text-right font-mono">${sinceHtml}</td>
                <td class="py-2.5 px-3 text-center">
                  <a href="${fileUrl}" target="_blank" rel="noopener noreferrer" class="inline-flex items-center justify-center p-1.5 rounded-lg text-blue-600 dark:text-blue-400 hover:bg-blue-50 dark:hover:bg-blue-950/60 transition-colors" title="View exchange PDF filing">
                    📄
                  </a>
                </td>
              </tr>
            `;
          }).join('')}
        </tbody>
      </table>
    </div>
  `;
}

function renderPagination(mount, meta, container) {
  const total = meta.total || 0;
  const page = meta.page || 1;
  const totalPages = meta.total_pages || 1;
  const pageSize = meta.page_size || 50;

  const start = total > 0 ? (page - 1) * pageSize + 1 : 0;
  const end = Math.min(page * pageSize, total);

  mount.innerHTML = `
    <div class="text-slate-500 dark:text-slate-400 font-medium">
      Showing <span class="font-bold text-slate-800 dark:text-slate-200">${start}–${end}</span> of <span class="font-bold text-slate-800 dark:text-slate-200">${total.toLocaleString('en-IN')}</span> disclosures
    </div>
    <div class="flex items-center gap-2">
      <button 
        id="qrPagePrev" 
        class="px-2.5 py-1 rounded-lg border border-slate-200 dark:border-slate-700 font-semibold disabled:opacity-40 disabled:cursor-not-allowed hover:bg-slate-100 dark:hover:bg-slate-800"
        ${page <= 1 ? 'disabled' : ''}
      >
        Previous
      </button>
      <span class="font-semibold px-1 text-slate-700 dark:text-slate-300">
        Page ${page} of ${totalPages}
      </span>
      <button 
        id="qrPageNext" 
        class="px-2.5 py-1 rounded-lg border border-slate-200 dark:border-slate-700 font-semibold disabled:opacity-40 disabled:cursor-not-allowed hover:bg-slate-100 dark:hover:bg-slate-800"
        ${page >= totalPages ? 'disabled' : ''}
      >
        Next
      </button>
    </div>
  `;

  const btnPrev = mount.querySelector('#qrPagePrev');
  if (btnPrev) {
    btnPrev.addEventListener('click', () => {
      if (_currentFilters.page > 1) {
        _currentFilters.page--;
        loadDisclosuresData(container);
      }
    });
  }

  const btnNext = mount.querySelector('#qrPageNext');
  if (btnNext) {
    btnNext.addEventListener('click', () => {
      if (_currentFilters.page < totalPages) {
        _currentFilters.page++;
        loadDisclosuresData(container);
      }
    });
  }
}

/**
 * Lazy Batch Quotes Enhancement
 * For all visible rows missing CMP, invokes POST /api/quotes/batch to update inline prices
 */
async function refreshMissingQuotes(container, items) {
  const missing = items.filter(it => !it.cmp).map(it => it.symbol).slice(0, 50);
  if (missing.length === 0) return;

  try {
    const res = await fetch('/api/quotes/batch', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ symbols: missing, force: false })
    });
    if (!res.ok) return;
    const body = await res.json();
    const quotes = body.quotes || {};

    for (const [sym, q] of Object.entries(quotes)) {
      const qMount = container.querySelector(`#quote_${sym}`);
      if (qMount && q && q.cmp) {
        const chg = q.change_pct !== null ? q.change_pct : 0.0;
        const chgSign = chg >= 0 ? '+' : '';
        const chgColor = chg >= 0 ? 'text-emerald-600 dark:text-emerald-400' : 'text-rose-600 dark:text-rose-400';
        qMount.innerHTML = `₹${q.cmp.toLocaleString('en-IN', { maximumFractionDigits: 2 })} <span class="${chgColor}">(${chgSign}${chg.toFixed(2)}%)</span>`;
      }
    }
  } catch (e) {
    // Graceful silent fallback to maintain pristine table rendering
  }
}
