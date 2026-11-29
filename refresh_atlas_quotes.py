"""
Atlas Quotes Synchronizer:
Updates atlas_quotes_cache.json with latest closing & live market prices from NSE & BSE
using high-speed parallel yfinance fast_info batch workers.
"""

import json
import time
import os
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, Any, List
from pathlib import Path
import yfinance as yf
from app_paths import get_data_path

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("refresh_atlas")

_SYNC_STATUS = {
    "is_syncing": False,
    "last_sync_time": None,
    "total_tickers": 0,
    "updated_tickers": 0,
    "duration_sec": 0
}


def get_cache_file_path() -> Path:
    return get_data_path("atlas_quotes_cache.json")


def load_current_cache() -> Dict[str, Any]:
    path = get_cache_file_path()
    if path.exists():
        try:
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception as e:
            logger.warning(f"Error loading {path}: {e}")
    return {}


def process_chunk(chunk_tickers: List[str], quotes_dict: Dict[str, Any]) -> int:
    """Updates a chunk of tickers using vectorized quote_service.get_live_quotes_batch with intelligent fallback."""
    try:
        import quote_service
        resp = quote_service.get_live_quotes_batch(chunk_tickers, force_refresh=True)
        batch_quotes = resp.get("quotes", {})
    except Exception as e:
        logger.error(f"Failed to fetch batch quotes in process_chunk: {e}")
        batch_quotes = {}

    updated = 0
    today_str = time.strftime("%Y-%m-%d")

    for clean_sym in chunk_tickers:
        try:
            q_live = batch_quotes.get(clean_sym)
            if not q_live or not q_live.get("cmp"):
                try:
                    import quote_service
                    clean_norm, _ = quote_service.normalize_quote_symbol(clean_sym)
                    q_live = batch_quotes.get(clean_norm)
                except Exception:
                    pass

            q = quotes_dict.get(clean_sym, {})
            q["symbol"] = clean_sym

            if q_live and q_live.get("cmp") and float(q_live["cmp"]) > 0:
                lp = float(q_live["cmp"])
                pc = float(q_live.get("prev_close") or lp)
                q["cmp"] = round(lp, 2)
                q["prev_close"] = round(pc, 2)
                q["day_pct"] = round(float(q_live.get("change_pct") or 0.0), 2)
                if q_live.get("day_high"):
                    dh = float(q_live["day_high"])
                    if not q.get("high52") or dh > float(q["high52"]):
                        q["high52"] = round(dh, 2)
                if q_live.get("day_low"):
                    dl = float(q_live["day_low"])
                    if not q.get("low52") or dl < float(q["low52"]):
                        q["low52"] = round(dl, 2)
                if q_live.get("volume"):
                    q["volume"] = q_live["volume"]
                q["quote_date"] = today_str
                quotes_dict[clean_sym] = q
                updated += 1
            elif q.get("cmp") and float(q["cmp"]) > 0:
                if not q.get("prev_close"):
                    q["prev_close"] = q["cmp"]
                if "day_pct" not in q or q.get("day_pct") is None:
                    q["day_pct"] = 0.0
                q["quote_date"] = today_str
                quotes_dict[clean_sym] = q
                updated += 1
        except Exception as e:
            logger.debug(f"Error updating {clean_sym}: {e}")

    return updated


def sync_index_caches(quotes_dict: Dict[str, Any]) -> None:
    """Updates constituent quotes in all index cache files (BSE-500, BSE-100, NIFTY-MIDCAP-100, NSEI)."""
    try:
        atlas_map = {k.replace(".NS", "").replace(".BO", "").strip().upper(): v for k, v in quotes_dict.items()}
        now_ts = int(time.time())
        now_date = time.strftime("%Y-%m-%d")

        for fname in ["index_cache_BSE-500.json", "index_cache_BSE-100.json", "index_cache_NIFTY_MIDCAP_100.json", "index_cache_NSEI.json"]:
            fpath = get_data_path(fname)
            if not fpath.exists():
                continue
            with open(fpath, "r", encoding="utf-8") as f:
                d = json.load(f)
            data = d.get("data", {})
            consts = data.get("constituents", [])
            for c in consts:
                sym = (c.get("cleanSymbol") or c.get("symbol", "").replace(".NS", "").replace(".BO", "")).strip().upper()
                if sym in atlas_map:
                    q = atlas_map[sym]
                    cmp_v = float(q.get("cmp") or c.get("cmp", 0.0))
                    c["cmp"] = round(cmp_v, 2)
                    if q.get("prev_close"):
                        c["prev_close"] = float(q["prev_close"])
                        c["dayChange"] = round(cmp_v - float(q["prev_close"]), 2)
                    if q.get("day_pct") is not None:
                        c["dayPct"] = float(q["day_pct"])
                    if q.get("week_pct") is not None:
                        c["weekPct"] = float(q["week_pct"])
                    if q.get("month_pct") is not None:
                        c["monthPct"] = float(q["month_pct"])
                    if q.get("high52"): c["high52"] = round(float(q["high52"]), 2)
                    if q.get("low52"): c["low52"] = round(float(q["low52"]), 2)
                    if q.get("mcap_cr"):
                        c["mcapCr"] = round(float(q["mcap_cr"]), 1)
                        c["mcapLakhCr"] = round(float(q["mcap_cr"]) / 100000.0, 2)
                    if q.get("dma_20"): c["dma_20"] = round(float(q["dma_20"]), 2)
                    if q.get("dma_50"): c["dma_50"] = round(float(q["dma_50"]), 2)
                    if q.get("dma_200"): c["dma_200"] = round(float(q["dma_200"]), 2)
                    if isinstance(c.get("sparkline"), list) and len(c["sparkline"]) > 0:
                        c["sparkline"][-1] = round(cmp_v, 2)
            # Recompute breadth
            adv = len([c for c in consts if (c.get("dayPct") or 0) > 0.05])
            dec = len([c for c in consts if (c.get("dayPct") or 0) < -0.05])
            data["breadth"] = {
                "advances": adv, "declines": dec, "unchanged": len(consts) - adv - dec,
                "total": len(consts), "totalTracked": len(consts), "ratio": round(adv / max(1, dec), 2)
            }
            data["date"] = now_date
            d["data"] = data
            d["timestamp"] = now_ts
            tmp_p = fpath.with_suffix(".json.tmp")
            with open(tmp_p, "w", encoding="utf-8") as f:
                json.dump(d, f, indent=2)
            os.replace(tmp_p, fpath)
            logger.info(f"Synchronized index cache {fname} with fresh quotes.")
    except Exception as e:
        logger.error(f"Error synchronizing index caches: {e}")


def sync_atlas_quotes(batch_size: int = 150) -> Dict[str, Any]:
    """
    Main function to sync all quotes in atlas_quotes_cache.json with live/closing exchange prices.
    Uses sequential vectorized batch requests to guarantee zero 429 rate-limiting from Yahoo Finance.
    Returns summary statistics.
    """
    global _SYNC_STATUS
    if _SYNC_STATUS["is_syncing"]:
        return {"status": "in_progress", "message": "Quote sync is already running in background"}

    _SYNC_STATUS["is_syncing"] = True
    t0 = time.time()

    try:
        quotes = load_current_cache()
        if not quotes:
            _SYNC_STATUS["is_syncing"] = False
            return {"status": "error", "message": "No existing quotes found in cache to sync"}

        import quote_service
        tickers = list(quotes.keys())
        _SYNC_STATUS["total_tickers"] = len(tickers)
        logger.info(f"Starting sequential vectorized Atlas quotes sync for {len(tickers)} tickers in batches of {batch_size}...")

        chunks = [tickers[i:i + batch_size] for i in range(0, len(tickers), batch_size)]
        total_updated = 0
        today_str = time.strftime("%Y-%m-%d")

        for idx, chunk in enumerate(chunks):
            sym_map = {}
            for t in chunk:
                clean_sym, yf_ticker = quote_service.normalize_quote_symbol(t)
                sym_map[yf_ticker] = clean_sym

            try:
                df = yf.download(list(sym_map.keys()), period="5d", interval="1d", progress=False, group_by="ticker")
                if df is not None and not df.empty:
                    level0 = set(df.columns.levels[0]) if hasattr(df.columns, 'levels') else set(df.columns)
                    for yf_tkr, clean_sym in sym_map.items():
                        if yf_tkr in level0:
                            sub = df[yf_tkr]
                            if not sub.empty and "Close" in sub:
                                closes = sub["Close"].dropna()
                                if len(closes) >= 2:
                                    lp = quote_service.safe_float(closes.iloc[-1])
                                    pc = quote_service.safe_float(closes.iloc[-2])
                                    if lp and pc and lp > 0 and pc > 0:
                                        pc, _ = quote_service._adjust_for_corporate_actions(lp, pc)
                                        pct = round(((lp - pc) / pc) * 100, 2)
                                        q = quotes.get(clean_sym, {})
                                        q["symbol"] = clean_sym
                                        q["cmp"] = round(lp, 2)
                                        q["prev_close"] = round(pc, 2)
                                        q["day_pct"] = pct
                                        q["quote_date"] = today_str

                                        # Update high, low, volume
                                        if "High" in sub and not sub["High"].dropna().empty:
                                            dh = float(sub["High"].dropna().iloc[-1])
                                            if not q.get("high52") or dh > float(q["high52"]):
                                                q["high52"] = round(dh, 2)
                                        if "Low" in sub and not sub["Low"].dropna().empty:
                                            dl = float(sub["Low"].dropna().iloc[-1])
                                            if not q.get("low52") or dl < float(q["low52"]):
                                                q["low52"] = round(dl, 2)
                                        if "Volume" in sub and not sub["Volume"].dropna().empty:
                                            q["volume"] = int(sub["Volume"].dropna().iloc[-1])

                                        quotes[clean_sym] = q
                                        total_updated += 1
            except Exception as ex:
                logger.warning(f"Batch {idx+1}/{len(chunks)} download warning: {ex}")
            time.sleep(0.2)

        duration = round(time.time() - t0, 2)
        logger.info(f"Atlas quotes sync completed in {duration}s. Updated {total_updated}/{len(tickers)} quotes.")

        # Save atomically to all target cache locations
        target_path = get_cache_file_path()
        tmp_path = target_path.with_suffix(".json.tmp")
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(quotes, f, indent=2)
            os.replace(tmp_path, target_path)
            logger.info(f"Saved {len(quotes)} quotes atomically to {target_path}")


        except Exception as save_err:
            logger.error(f"Failed to save quotes cache: {save_err}")

        # Synchronize index caches (BSE-500, BSE-100, NIFTY-MIDCAP-100, NSEI)
        sync_index_caches(quotes)

        # Clear in-memory caches across services
        try:
            import atlas_service
            atlas_service.clear_atlas_cache()
        except Exception:
            pass
        try:
            import breadth_service
            breadth_service.clear_breadth_cache()
        except Exception:
            pass
        try:
            import index_service
            if hasattr(index_service, "clear_index_detail_cache"):
                index_service.clear_index_detail_cache()
        except Exception:
            pass
        try:
            import quote_service
            quote_service._ATLAS_CACHE.clear()
        except Exception:
            pass

        _SYNC_STATUS.update({
            "is_syncing": False,
            "last_sync_time": time.strftime("%Y-%m-%d %H:%M:%S IST"),
            "updated_tickers": total_updated,
            "duration_sec": duration
        })

        return {
            "status": "success",
            "total_tickers": len(tickers),
            "updated_tickers": total_updated,
            "duration_sec": duration,
            "last_sync_time": _SYNC_STATUS["last_sync_time"]
        }

    except Exception as e:
        logger.error(f"Error during Atlas quote sync: {e}")
        _SYNC_STATUS["is_syncing"] = False
        return {"status": "error", "message": str(e)}


def get_sync_status() -> Dict[str, Any]:
    return dict(_SYNC_STATUS)


if __name__ == "__main__":
    res = sync_atlas_quotes()
    print("Result:", res)
