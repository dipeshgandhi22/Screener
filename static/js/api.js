
/**
 * api.js - Centralized API Gateway & Data Envelope Parser
 * Parses { data, meta } contract, handles freshness indicators, and provides clean fetch helpers.
 */

let _lastApiMeta = null;

export function getLastApiMeta() {
  return _lastApiMeta;
}

export async function apiFetch(url, options = {}) {
  try {
    const res = await fetch(url, {
      ...options,
      headers: {
        'Accept': 'application/json',
        ...(options.headers || {})
      }
    });

    if (!res.ok) {
      throw new Error(`HTTP Error ${res.status}: ${res.statusText}`);
    }

    const payload = await res.json();

    // Normalize envelope if { data, meta } or additive { ..., meta } is returned
    if (payload && payload.data !== undefined && payload.meta !== undefined) {
      _lastApiMeta = payload.meta;
      return payload;
    }

    if (payload && payload.meta !== undefined && typeof payload === 'object') {
      _lastApiMeta = payload.meta;
      return {
        data: payload,
        meta: payload.meta
      };
    }

    const fallbackMeta = {
      source: 'unreported',
      as_of: null,
      freshness: 'unknown',
      warnings: ['Endpoint did not provide data provenance or freshness metadata']
    };
    _lastApiMeta = fallbackMeta;
    return {
      data: payload,
      meta: fallbackMeta
    };
  } catch (err) {
    console.error(`API Fetch failed for ${url}:`, err);
    const errMeta = {
      source: 'unavailable',
      freshness: 'unavailable',
      warnings: [err.message]
    };
    _lastApiMeta = errMeta;
    return {
      data: null,
      meta: errMeta
    };
  }
}

export async function apiFetchRaw(url, options = {}) {
  const res = await fetch(url, {
    ...options,
    headers: {
      'Accept': 'application/json',
      ...(options.headers || {})
    }
  });
  return {
    ok: res.ok,
    status: res.status,
    statusText: res.statusText,
    headers: res.headers,
    text: () => res.text(),
    json: async () => {
      const payload = await res.json();
      if (payload && payload.meta !== undefined) {
        _lastApiMeta = payload.meta;
      }
      if (payload && payload.data !== undefined && payload.meta !== undefined && Object.keys(payload).length === 2) {
        return payload.data;
      }
      return payload;
    }
  };
}

if (typeof window !== 'undefined') {
  window.__apiClient = { apiFetch, apiFetchRaw, getLastApiMeta };
}

export async function postSync(job = 'all') {
  return apiFetch('/api/system/sync', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ job })
  });
}

export async function getSystemHealth() {
  return apiFetch('/api/system/health');
}

export async function getIdeaConvergence(params = {}) {
  const query = new URLSearchParams();
  if (params.sector) query.set('sector', params.sector);
  if (params.segment) query.set('segment', params.segment);
  if (params.mcap_bucket) query.set('mcap_bucket', params.mcap_bucket);
  if (params.min_score) query.set('min_score', params.min_score);

  return apiFetch(`/api/discovery/convergence?${query.toString()}`);
}
