/**
 * overview.js - Overview Intelligence View Module
 * Bridges to the overview dashboard, rendering freshness badges and live market widgets.
 */

import { apiFetch } from '../api.js';
import { renderFreshnessBadge } from '../components/freshnessBadge.js';

export async function renderOverviewView(container) {
  // If window.switchView is available, delegate view toggle to preserve all Chart.js instances
  if (typeof window.switchView === 'function') {
    window.switchView('overview');
  }

  // Update freshness badge on overview header if available
  const badgeContainer = document.getElementById('overviewFreshnessBadge');
  if (badgeContainer) {
    const health = await apiFetch('/api/system/health');
    badgeContainer.innerHTML = renderFreshnessBadge(health.meta || {});
  }
}
