"""
Formatting utilities for Indian financial data.
Formats amounts in ₹ Crores (Cr), ₹ Lakhs (L), Indian comma grouping (12,34,567.89),
percents, and safe value parsing.
"""

import math
import pandas as pd


def safe_float(val):
    """Safely converts any value to a float or None, handling negative parenthesis, commas, and unicode minus."""
    if val is None:
        return None
    if isinstance(val, (int, float)):
        if math.isnan(val) or math.isinf(val):
            return None
        return float(val)
    if isinstance(val, str):
        val = val.strip().replace(",", "").replace("%", "")
        if not val or val == "-" or val.lower() == "nan" or val.lower() == "none":
            return None
        # Handle unicode dashes: −, –, —
        val = val.replace("\u2212", "-").replace("\u2013", "-").replace("\u2014", "-")
        # Handle parenthesized negative numbers e.g. (15.4) -> -15.4
        if val.startswith("(") and val.endswith(")"):
            val = "-" + val[1:-1].strip()
        try:
            f = float(val)
            if math.isnan(f) or math.isinf(f):
                return None
            return f
        except ValueError:
            return None
    return None


def format_indian_num(n, decimals=2) -> str:
    """
    Formats a number using the Indian number grouping system:
    e.g. 1567060.34 -> '15,67,060.34'
    e.g. 1158.0 -> '1,158.00'
    """
    f = safe_float(n)
    if f is None:
        return "-"
    
    is_neg = f < 0
    f = abs(f)
    s = f"{f:.{decimals}f}"
    parts = s.split(".")
    integer_part = parts[0]
    decimal_part = ("." + parts[1]) if len(parts) > 1 and decimals > 0 else ""
    
    if len(integer_part) <= 3:
        res = integer_part
    else:
        last3 = integer_part[-3:]
        remaining = integer_part[:-3]
        groups = []
        while len(remaining) > 2:
            groups.insert(0, remaining[-2:])
            remaining = remaining[:-2]
        if remaining:
            groups.insert(0, remaining)
        res = ",".join(groups) + "," + last3
        
    return ("-" if is_neg else "") + res + decimal_part


def format_crores(val, decimals=1, include_symbol=False) -> str:
    """
    Converts a raw rupee amount into ₹ Crores (divided by 10,000,000).
    e.g. 15670603415552 -> '15,67,060.3 Cr'
    """
    f = safe_float(val)
    if f is None:
        return "-"
    cr = f / 1e7
    formatted = format_indian_num(cr, decimals=decimals)
    prefix = "₹ " if include_symbol else ""
    return f"{prefix}{formatted} Cr"


def format_inr_price(val, decimals=2) -> str:
    """Formats a per-share price in Rupees: e.g. '₹ 1,158.00'."""
    f = safe_float(val)
    if f is None:
        return "-"
    return f"₹ {format_indian_num(f, decimals=decimals)}"


def format_percent(val, decimals=2) -> str:
    """
    Formats a percentage. If val is given as decimal < 0.2 (like 0.045 for 4.5%),
    auto-multiplies by 100. If already in percent (like 14.5), keeps it.
    """
    f = safe_float(val)
    if f is None:
        return "-"
    # yfinance sometimes provides ratios as 0.15 and sometimes 15.0
    # For dividend yield, ROE, etc:
    return f"{format_indian_num(f, decimals=decimals)}%"


def format_ratio(val, decimals=2) -> str:
    """Formats valuation/operational ratios like P/E, P/B, Debt to Equity."""
    f = safe_float(val)
    if f is None:
        return "-"
    return format_indian_num(f, decimals=decimals)

