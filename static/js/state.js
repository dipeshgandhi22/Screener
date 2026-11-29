/**
 * state.js - Shared Reactive State Store
 */

export const state = {
  activeTab: 'convergence',
  health: {
    market_open: false,
    timestamp_ist: null,
    table_row_counts: {},
    last_sync_jobs: [],
    freshness: 'live'
  },
  convergence: {
    sector: 'all',
    segment: '',
    mcap_bucket: '',
    min_score: 40,
    loading: false,
    data: null
  },
  listeners: new Set(),

  subscribe(listener) {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  },

  notify(event, payload) {
    this.listeners.forEach(fn => fn(event, payload));
  }
};

export const appState = state;
