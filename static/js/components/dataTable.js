/**
 * dataTable.js - Reusable Sortable & Filterable Data Table
 */

export function createDataTable({ columns, data, onRowClick, tableId = 'data-table' }) {
  let sortKey = columns[0].key;
  let sortAsc = false;

  const renderHeaders = () => `
    <tr class="bg-slate-900/90 text-slate-400 text-[11px] uppercase tracking-wider border-b border-slate-800">
      ${columns.map(col => `
        <th class="py-3 px-4 font-bold text-left cursor-pointer hover:text-amber-400 select-none transition-colors"
            onclick="window._tableSort('${tableId}', '${col.key}')">
          <div class="inline-flex items-center gap-1.5">
            <span>${col.label}</span>
            <span class="text-[9px] text-slate-500">${col.key === sortKey ? (sortAsc ? '▲' : '▼') : '↕'}</span>
          </div>
        </th>
      `).join('')}
    </tr>
  `;

  const renderRows = (sortedData) => {
    if (!sortedData || sortedData.length === 0) {
      return `
        <tr>
          <td colspan="${columns.length}" class="py-12 text-center text-slate-500 text-sm">
            No matching securities found. Adjust filters to broaden your search.
          </td>
        </tr>
      `;
    }

    return sortedData.map(row => `
      <tr class="border-b border-slate-800/60 hover:bg-slate-800/40 transition-colors text-xs text-slate-300 ${onRowClick ? 'cursor-pointer' : ''}"
          ${onRowClick ? `onclick="${onRowClick}('${row.symbol || row.id}')"` : ''}>
        ${columns.map(col => `
          <td class="py-3 px-4 ${col.align === 'right' ? 'text-right' : 'text-left'} ${col.className || ''}">
            ${col.render ? col.render(row[col.key], row) : (row[col.key] ?? '-')}
          </td>
        `).join('')}
      </tr>
    `).join('');
  };

  return {
    renderHeaders,
    renderRows
  };
}
