import datetime
import math
from api_client import get_api
import re
from datetime import datetime


STRIKE_STEP = 100
DEFAULT_UNDERLYING = "NIFTY"
UNDERLYING_QTY = {
    "NIFTY": 75,
    "BANKNIFTY": 25,
    "SENSEX": 5
}

api = get_api()

def parse_expiry_string(expiry):
    if not expiry:
        return None
    s = str(expiry).strip().upper()
    try:
        if len(s) == 7 and s[2:5].isalpha():
            return s
        dt = datetime.datetime.fromisoformat(s)
        return dt.strftime("%d%b%y").upper()
    except Exception:
        for fmt in ("%d-%m-%Y", "%d/%m/%Y", "%Y%m%d"):
            try:
                dt = datetime.datetime.strptime(s, fmt)
                return dt.strftime("%d%b%y").upper()
            except Exception:
                continue
    return None

import re

def parse_ticker_info(tradesymbol):
    """
    Extract underlying, expiry, strike, and option type from ticker.
    Example: NIFTY251014C18000
    - underlying: NIFTY
    - expiry_ddmmmyy: 14OCT25
    - type: CALL / PUT
    - strike: 18000
    """
    m = re.match(r"([A-Z]+)(\d{2})(\d{3})(\d{2})([CP])(\d+)", tradesymbol)
    if not m:
        raise ValueError(f"Invalid ticker format: {tradesymbol}")
    
    underlying = m.group(1)
    dd = m.group(2)
    mm_numeric = m.group(3)
    yy = m.group(4)
    option_type = "CALL" if m.group(5) == "C" else "PUT"
    strike = m.group(6)

    # Convert numeric month to text
    months = ["JAN","FEB","MAR","APR","MAY","JUN","JUL","AUG","SEP","OCT","NOV","DEC"]
    mm_text = months[int(mm_numeric)-1]

    expiry_ddmmmyy = f"{dd}{mm_text}{yy}"

    return underlying, expiry_ddmmmyy, option_type, int(strike)


def choose_1step_itm_strike(underlying_spot, option_type):
    if option_type == "C":
        return int(math.floor(underlying_spot / STRIKE_STEP) * STRIKE_STEP)
    else:
        return int(math.ceil(underlying_spot / STRIKE_STEP) * STRIKE_STEP)

def build_option_symbol(underlying, expiry_ddmmmyy, option_type, strike):
    return f"{underlying}{expiry_ddmmmyy}{option_type}{strike}"

def parse_payload(payload):
    result = {}

    # 1. Side & type
    side_in = str(payload.get("side", "")).strip().upper()    # LONG / SHORT
    # type_in = str(payload.get("type", "")).strip().upper()    # CALL / PUT
    if side_in not in ("LONG", "SHORT"):
        raise ValueError("Invalid side (use LONG or SHORT)")
    # if type_in not in ("CALL", "PUT"):
    #     raise ValueError("Invalid type (use CALL or PUT)")
    result["side"] = side_in
    # result["option_type"] = "C" if type_in == "CALL" else "P"
    
    # 2. Underlying
    underlying = str(payload.get("underlying", DEFAULT_UNDERLYING)).upper()
    result["underlying"] = underlying

    # 3. Expiry
    # expiry_ddmmmyy = parse_expiry_string(payload.get("expiry"))
    # if not expiry_ddmmmyy:
    #     raise ValueError("Missing/invalid expiry (provide DDMMMYY or YYYY-MM-DD)")
    # result["expiry_ddmmmyy"] = expiry_ddmmmyy

    # 4. Quantity
    # qty = int(payload.get("qty", UNDERLYING_QTY.get(underlying, list(UNDERLYING_QTY.values())[0])))
    # result["qty"] = 75
    # import inspect
    # print(f"Line {inspect.currentframe().f_lineno}: side_in={side_in}, underlying={side_in}, current_side={current_side}")

    # 5. Underlying LTP
    # underlying_ltp = payload.get("underlying_price") or api.get_ltp(underlying)
    # if underlying_ltp is None and not payload.get("strike"):
    #     raise ValueError("Cannot determine underlying LTP; provide 'underlying_price' or explicit 'strike'.")
    # result["underlying_ltp"] = float(underlying_ltp) if underlying_ltp else None

    # 6. Strike
    # if payload.get("strike"):
    #     strike = int(payload.get("strike"))
    # else:
    #     strike = choose_1step_itm_strike(result["underlying_ltp"], result["option_type"])
    # result["strike"] = strike

    # 7. Tradesymbol
    # result["tradesymbol"] = build_option_symbol(underlying, expiry_ddmmmyy, result["option_type"], strike)

    # 8. Optional reentry attempts
    # result["reentry_attempts"] = int(payload.get("reentry_attempts", -1))

    return result



def tv_to_shoonya(tv_ticker: str) -> str:
    # Clean up any unwanted characters (quotes, spaces, etc.)
    tv_ticker = re.sub(r'[^A-Za-z0-9CP]', '', tv_ticker.upper())
    print(f"Cleaned tv_ticker: {repr(tv_ticker)}")

    match = re.match(r"([A-Z]+)(\d{2})(\d{2})(\d{2})([CP]\d+)", tv_ticker)
    if not match:
        raise ValueError(f"Invalid TV ticker format: {tv_ticker}")

    symbol, year, month, day, option_part = match.groups()
    expiry_date = datetime.strptime(f"{day}{month}{year}", "%d%m%y")
    shoonya_expiry = expiry_date.strftime("%d%b%y").upper()
    return f"{symbol}{shoonya_expiry}{option_part}"



# {
#   "underlying": "NIFTY",
#   "expiry": "2025-10-09",
#   "underlying_price": 24450,
#   "qty": 75,
#   "side": "LONG",
#   "type": "CALL",
#   "reentry_attempts": -1
# }

