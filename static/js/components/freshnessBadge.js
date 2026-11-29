
/**
 * freshnessBadge.js - UI Component for Data Freshness Badging
 * Renders Live / EOD (Date) / Stale / Unavailable pills with source provenance tooltips.
 */

export function renderFreshnessBadge(meta = {}) {
  const freshness = (meta.freshness || 'unknown').toLowerCase();
  const source = meta.source || 'Not reported';
  const asOf = meta.as_of ? new Date(meta.as_of).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' }) : '';
  const dateStr = meta.as_of ? meta.as_of.substring(0, 10) : '';

  let colorClasses = 'bg-emerald-950/80 text-emerald-400 border-emerald-800/80';
  let dotClass = 'bg-emerald-400 animate-pulse';
  let label = 'LIVE';

  if (freshness === 'eod') {
    colorClasses = 'bg-sky-950/80 text-sky-400 border-sky-800/80';
    dotClass = 'bg-sky-400';
    label = `EOD (${dateStr || 'Settled'})`;
  } else if (freshness === 'stale') {
    colorClasses = 'bg-amber-950/80 text-amber-400 border-amber-800/80';
    dotClass = 'bg-amber-400';
    label = 'STALE CACHE';
  } else if (freshness === 'unavailable') {
    colorClasses = 'bg-rose-950/80 text-rose-400 border-rose-800/80';
    dotClass = 'bg-rose-400';
    label = 'UNAVAILABLE';
  } else {
    colorClasses = 'bg-slate-800/80 text-slate-400 border-slate-700/80';
    dotClass = 'bg-slate-500';
    label = 'UNKNOWN';
  }

  return `
    <span class="inline-flex items-center gap-1.5 px-2 py-0.5 rounded-full text-[10px] font-semibold tracking-wider border shadow-2xs ${colorClasses}"
          title="Data Source: ${source}&#10;As Of: ${meta.as_of || 'N/A'}&#10;Freshness: ${freshness.toUpperCase()}">
      <span class="w-1.5 h-1.5 rounded-full ${dotClass}"></span>
      <span>${label}</span>
      ${asOf && freshness === 'live' ? `<span class="text-slate-400 font-normal">(${asOf})</span>` : ''}
    </span>
  `;
}

export function renderMetricWithFallback(val, suffix = '', fallbackUrl = null) {
  if (val === null || val === undefined || isNaN(val)) {
    return `
      <span class="text-slate-500 font-mono inline-flex items-center gap-1 text-[11px]" title="Metric unavailable from free exchange feeds">
        N/A
        ${fallbackUrl ? `<a href="${fallbackUrl}" target="_blank" rel="noopener noreferrer" class="text-amber-400 hover:text-amber-300 transition-colors" title="View exchange filing directly">↗</a>` : ''}
      </span>
    `;
  }
  return `<span class="font-mono text-slate-200">${val}${suffix}</span>`;
}
