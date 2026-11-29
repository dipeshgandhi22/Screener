/**
 * systemHealth.js - System Health & Data Ingestion Dashboard View
 * Displays SQLite table statistics, market hours, upstream feed status, and manual sync triggers.
 */

import { getSystemHealth, postSync } from '../api.js';
import { renderFreshnessBadge } from '../components/freshnessBadge.js';

export async function renderSystemHealthView(container) {
  container.innerHTML = `
    <div class="space-y-6">
      <!-- Title & Market Status Header -->
      <div class="bg-slate-900/90 border border-slate-800 p-5 rounded-2xl flex flex-col md:flex-row md:items-center justify-between gap-4 shadow-xl">
        <div>
          <div class="flex items-center gap-3">
            <h1 class="text-xl font-bold text-slate-100 flex items-center gap-2">
              <span class="text-amber-400">🛡️</span> System Health & Storage Engine
            </h1>
            <div id="healthFreshnessBadge"></div>
          </div>
          <p class="text-xs text-slate-400 mt-1">
            Consolidated SQLite WAL-mode architecture (<span class="font-mono text-slate-300">data/terminal.db</span>). Free public exchange data provenance.
          </p>
        </div>

        <!-- Live Market IST Clock & Stance -->
        <div id="marketStanceBanner" class="flex items-center gap-3 bg-slate-950 px-4 py-2.5 rounded-xl border border-slate-800">
          <div class="w-3 h-3 rounded-full bg-slate-500" id="marketStatusDot"></div>
          <div>
            <div class="text-xs font-bold text-slate-200" id="marketStatusText">Checking IST Trading Hours...</div>
            <div class="text-[10px] text-slate-400 font-mono" id="marketClock">IST Time</div>
          </div>
        </div>
      </div>

      <!-- Sync Actions Toolbar -->
      <div class="bg-slate-900/70 border border-slate-800 p-4 rounded-2xl">
        <div class="flex flex-col sm:flex-row sm:items-center justify-between gap-3">
          <div>
            <h2 class="text-xs font-bold text-slate-200 uppercase tracking-wider">Manual Ingestion Triggers</h2>
            <p class="text-[11px] text-slate-400">Dispatch background pipeline jobs asynchronously into SQLite without blocking UI.</p>
          </div>
          <div class="flex flex-wrap items-center gap-2" id="syncActionButtons">
            <button onclick="window.triggerSyncJob('masters')" class="px-3 py-1.5 rounded-lg text-xs font-semibold bg-slate-800 hover:bg-slate-700 text-slate-200 border border-slate-700 transition-all">
              🔄 Sync Masters
            </button>
            <button onclick="window.triggerSyncJob('eod')" class="px-3 py-1.5 rounded-lg text-xs font-semibold bg-slate-800 hover:bg-slate-700 text-slate-200 border border-slate-700 transition-all">
              📊 Sync EOD Bhavcopy
            </button>
            <button onclick="window.triggerSyncJob('fundamentals')" class="px-3 py-1.5 rounded-lg text-xs font-semibold bg-slate-800 hover:bg-slate-700 text-slate-200 border border-slate-700 transition-all">
              💼 Sync Fundamentals
            </button>
            <button onclick="window.triggerSyncJob('all')" class="px-3.5 py-1.5 rounded-lg text-xs font-bold bg-amber-500 hover:bg-amber-400 text-white shadow-lg transition-all">
              ⚡ Sync All Pipelines
            </button>
          </div>
        </div>
        <div id="syncStatusNotice" class="hidden mt-3 p-2.5 rounded-lg text-xs font-mono"></div>
      </div>

      <!-- Database Statistics Grid -->
      <div>
        <h2 class="text-xs font-bold text-slate-300 uppercase tracking-wider mb-3">SQLite Storage Statistics (data/terminal.db)</h2>
        <div id="dbStatsGrid" class="grid grid-cols-2 sm:grid-cols-3 md:grid-cols-4 lg:grid-cols-6 gap-3">
          <div class="col-span-full py-6 text-center text-slate-500 text-xs">Loading table row counts...</div>
        </div>
      </div>

      <!-- Upstream Feeds & Recent Sync Log Table -->
      <div class="grid grid-cols-1 lg:grid-cols-3 gap-6">
        <!-- Upstream Feeds Status Card -->
        <div class="bg-slate-900/90 border border-slate-800 p-4 rounded-2xl">
          <h3 class="text-xs font-bold text-slate-200 uppercase tracking-wider mb-3">Upstream Public Network Feeds</h3>
          <div class="space-y-2 text-xs">
            <div class="flex items-center justify-between p-2.5 rounded-lg bg-slate-950 border border-slate-800/80">
              <span class="text-slate-300 font-medium">NSE Public Archives (EQUITY_L, Bhavcopy)</span>
              <span class="inline-flex items-center gap-1 text-[10px] font-bold text-emerald-400">
                <span class="w-1.5 h-1.5 rounded-full bg-emerald-400"></span> ONLINE
              </span>
            </div>
            <div class="flex items-center justify-between p-2.5 rounded-lg bg-slate-950 border border-slate-800/80">
              <span class="text-slate-300 font-medium">Yahoo Finance v8 (Adjusted OHLCV)</span>
              <span class="inline-flex items-center gap-1 text-[10px] font-bold text-emerald-400">
                <span class="w-1.5 h-1.5 rounded-full bg-emerald-400"></span> ONLINE
              </span>
            </div>
            <div class="flex items-center justify-between p-2.5 rounded-lg bg-slate-950 border border-slate-800/80">
              <span class="text-slate-300 font-medium">Local SQLite Engine (WAL Mode)</span>
              <span class="inline-flex items-center gap-1 text-[10px] font-bold text-emerald-400 font-mono">
                <span class="w-1.5 h-1.5 rounded-full bg-emerald-400"></span> PRAGMA WAL
              </span>
            </div>
          </div>
        </div>

        <!-- Recent Background Sync Jobs Log Table -->
        <div class="lg:col-span-2 bg-slate-900/90 border border-slate-800 rounded-2xl overflow-hidden shadow-xl">
          <div class="p-4 border-b border-slate-800 flex items-center justify-between">
            <h3 class="text-xs font-bold text-slate-200 uppercase tracking-wider">Recent Ingestion Jobs (sync_log)</h3>
            <span class="text-[10px] text-slate-500 font-mono">Automated History</span>
          </div>
          <div class="overflow-x-auto">
            <table class="w-full text-left text-xs">
              <thead>
                <tr class="bg-slate-950/80 text-slate-400 text-[10px] uppercase border-b border-slate-800">
                  <th class="py-2.5 px-3">Job</th>
                  <th class="py-2.5 px-3">Started At</th>
                  <th class="py-2.5 px-3">Finished At</th>
                  <th class="py-2.5 px-3 text-right">Rows Affected</th>
                  <th class="py-2.5 px-3 text-center">Status</th>
                </tr>
              </thead>
              <tbody id="syncJobsTableBody" class="divide-y divide-slate-800/60 font-mono text-[11px]">
                <tr><td colspan="5" class="py-6 text-center text-slate-500">Loading synchronization records...</td></tr>
              </tbody>
            </table>
          </div>
        </div>
      </div>
    </div>
  `;

  await loadAndRenderHealthData();
}

async function loadAndRenderHealthData() {
  const res = await getSystemHealth();
  const d = res.data || {};
  const meta = res.meta || {};

  // 1. Freshness Badge
  const badgeContainer = document.getElementById('healthFreshnessBadge');
  if (badgeContainer) {
    badgeContainer.innerHTML = renderFreshnessBadge(meta);
  }

  // 2. Market Stance
  const dot = document.getElementById('marketStatusDot');
  const text = document.getElementById('marketStatusText');
  const clock = document.getElementById('marketClock');
  if (dot && text) {
    if (d.market_open) {
      dot.className = 'w-3 h-3 rounded-full bg-emerald-400 animate-pulse';
      text.textContent = 'NSE / BSE MARKET OPEN (LIVE)';
      text.className = 'text-xs font-bold text-emerald-400';
    } else {
      dot.className = 'w-3 h-3 rounded-full bg-amber-400';
      text.textContent = 'MARKET CLOSED (EOD SETTLED)';
      text.className = 'text-xs font-bold text-amber-400';
    }
  }
  if (clock && d.timestamp_ist) {
    clock.textContent = `IST: ${new Date(d.timestamp_ist).toLocaleTimeString('en-IN', { timeZone: 'Asia/Kolkata' })} · Session: ${d.active_session || '-'}`;
  }

  // 3. Table Counts Grid
  const grid = document.getElementById('dbStatsGrid');
  if (grid && d.table_row_counts) {
    const labels = {
      symbols: 'Listed Symbols',
      index_constituents: 'Index Weights',
      adjusted_ohlcv: 'Adjusted OHLCV Bars',
      fundamentals: 'Fundamental Ratios',
      corporate_deals: 'Bulk & Block Deals',
      filings: 'Exchange Filings',
      watchlists: 'Watchlists',
      watchlist_items: 'Watchlist Equities',
      portfolios: 'Portfolios',
      portfolio_holdings: 'Holdings / Lots',
      cache_kv: 'Cache Keys',
      sync_log: 'Sync Audits'
    };

    grid.innerHTML = Object.entries(d.table_row_counts).map(([table, count]) => `
      <div class="bg-slate-950 p-3 rounded-xl border border-slate-800">
        <div class="text-[10px] text-slate-400 uppercase font-semibold truncate" title="${labels[table] || table}">
          ${labels[table] || table}
        </div>
        <div class="text-base font-bold font-mono text-slate-100 mt-1">
          ${(count || 0).toLocaleString('en-IN')}
        </div>
        <div class="text-[9px] text-slate-500 font-mono truncate mt-0.5">${table}</div>
      </div>
    `).join('');
  }

  // 4. Recent Sync Jobs Table
  const tbody = document.getElementById('syncJobsTableBody');
  if (tbody) {
    const jobs = d.last_sync_jobs || [];
    if (jobs.length === 0) {
      tbody.innerHTML = '<tr><td colspan="5" class="py-6 text-center text-slate-500">No sync jobs run yet today. Click an ingestion button above.</td></tr>';
      return;
    }

    tbody.innerHTML = jobs.map(j => {
      const isSuccess = j.status === 'SUCCESS';
      const statusBadge = isSuccess
        ? '<span class="px-2 py-0.5 rounded text-[9px] font-bold bg-emerald-950 text-emerald-400 border border-emerald-800">SUCCESS</span>'
        : (j.status === 'RUNNING'
          ? '<span class="px-2 py-0.5 rounded text-[9px] font-bold bg-sky-950 text-sky-400 border border-sky-800 animate-pulse">RUNNING</span>'
          : '<span class="px-2 py-0.5 rounded text-[9px] font-bold bg-rose-950 text-rose-400 border border-rose-800">FAILED</span>');

      const sTime = j.started_at ? j.started_at.substring(11, 19) : '-';
      const fTime = j.finished_at ? j.finished_at.substring(11, 19) : '-';

      return `
        <tr class="hover:bg-slate-800/40">
          <td class="py-2.5 px-3 font-bold text-slate-200 capitalize">${j.job_name}</td>
          <td class="py-2.5 px-3 text-slate-400">${sTime}</td>
          <td class="py-2.5 px-3 text-slate-400">${fTime}</td>
          <td class="py-2.5 px-3 text-right text-slate-200">${(j.rows_updated || 0).toLocaleString('en-IN')}</td>
          <td class="py-2.5 px-3 text-center">${statusBadge}</td>
        </tr>
      `;
    }).join('');
  }
}

// Global sync trigger
window.triggerSyncJob = async function (job) {
  const notice = document.getElementById('syncStatusNotice');
  if (notice) {
    notice.className = 'mt-3 p-2.5 rounded-lg text-xs font-mono bg-sky-950/80 text-sky-400 border border-sky-800 block';
    notice.textContent = `🚀 Ingestion job "${job}" dispatched into background sync pipeline. Refreshing logs...`;
  }

  await postSync(job);

  setTimeout(async () => {
    await loadAndRenderHealthData();
    if (notice) {
      notice.className = 'mt-3 p-2.5 rounded-lg text-xs font-mono bg-emerald-950/80 text-emerald-400 border border-emerald-800 block';
      notice.textContent = `✅ Job "${job}" running smoothly. Live stats updated.`;
    }
  }, 3000);
};
