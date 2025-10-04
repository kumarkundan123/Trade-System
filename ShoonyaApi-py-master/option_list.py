# option_list.py

# Main premium legs
PREMIUM_CALLS = [
    {"symbol": "NFO|44730"},   # Example CE
    {"symbol": "NFO|44652"},
]

PREMIUM_PUTS = [
    {"symbol": "NFO|44741"},   # Example PE
    {"symbol": "NFO|44661"},
]

# Hedge legs
HEDGE_CALLS = [
    {"symbol": "NFO|44836"},   # Hedge CE
]

HEDGE_PUTS = [
    {"symbol": "NFO|44535"},   # Hedge PE
]

# ✅ Configurable lot size
LOT_SIZE = 20
