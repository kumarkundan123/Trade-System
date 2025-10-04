import logging
import pyotp
from NorenRestApiPy.NorenApi import  NorenApi
logging.basicConfig(level=logging.DEBUG)

class ShoonyaApiPy(NorenApi):
    def __init__(self):
        NorenApi.__init__(self, host='https://api.shoonya.com/NorenWClientTP/', websocket='wss://api.shoonya.com/NorenWSTP/')        
        global api
        api = self

api = ShoonyaApiPy()
token = "ZI5ZAX3S7352XNT7Y4775BI5SP57V32J"

otp = pyotp.TOTP(token).now()

user        = 'FN100750'
u_pwd       = 'Adib#1985'
factor2     =  otp
vc          = 'FN100750_U'
app_key     = '69cfd90bfff4fa135af8f2e7df2d1d6d'
imei        = 'abc1234'

ret = api.login(userid=user, password=u_pwd, twoFA=factor2, vendor_code=vc, api_secret=app_key, imei=imei)


##########################################


import time
from datetime import datetime, timedelta
import os

# === STRATEGY CONFIG ===
INDEX_SYMBOL = 'NIFTY'
STRIKE_INTERVAL = 50
EXPIRY_DATE = '17JUL25'  # <- Change weekly as required
VWAP_WINDOW_MINUTES = 1
QTY = 75  # Fixed quantity
POLL_INTERVAL_SECONDS = 2

# === STRATEGY STATE ===
vwap_data = []  # Stores (timestamp, straddle_price)
current_position = None  # 'LONG', 'SHORT', or None

# === HELPER FUNCTIONS ===

def get_nifty_spot():
    try:
        data = api.get_quotes(exchange='NSE', token='26000')  # '26000' = NIFTY
        return float(data['lp']) if data and 'lp' in data else None
    except Exception as e:
        print(f"[ERROR] Fetching spot price: {e}")
        return None

def get_atm_strike(price):
    return int(round(price / STRIKE_INTERVAL) * STRIKE_INTERVAL)

def get_option_symbols(atm_strike):
    ce_symbol = f'NIFTY{EXPIRY_DATE}C{atm_strike}'
    pe_symbol = f'NIFTY{EXPIRY_DATE}P{atm_strike}'
    return ce_symbol, pe_symbol

def get_ltp(symbol):
    try:
        data = api.get_quotes(exchange='NFO', token=symbol)
        return float(data['lp']) if data and 'lp' in data else None
    except Exception as e:
        print(f"[ERROR] Fetching LTP for {symbol}: {e}")
        return None

def calculate_vwap(data):
    if not data:
        return None
    total_price = sum(price for ts, price in data)
    return total_price / len(data)

# === MAIN STRATEGY LOOP ===
print("🚀 Starting Dynamic ATM Straddle VWAP Strategy...")

while True:
    try:
        # Option to stop the loop by creating a 'stop.txt' file
        if os.path.exists("stop.txt"):
            print("🛑 Stop file detected. Exiting strategy.")
            break

        # Step 1: Fetch NIFTY Spot and ATM Strike
        spot_price = get_nifty_spot()
        if spot_price is None:
            print("⚠️ Unable to fetch NIFTY spot price.")
            time.sleep(POLL_INTERVAL_SECONDS)
            continue

        atm_strike = get_atm_strike(spot_price)
        atm_ce, atm_pe = get_option_symbols(atm_strike)

        # Step 2: Fetch LTPs of ATM CE and PE
        ce_ltp = get_ltp(atm_ce)
        pe_ltp = get_ltp(atm_pe)
        if ce_ltp is None or pe_ltp is None:
            print(f"⚠️ Could not fetch LTPs for {atm_ce}, {atm_pe}.")
            time.sleep(POLL_INTERVAL_SECONDS)
            continue

        # Step 3: Calculate straddle price and update VWAP buffer
        straddle_price = ce_ltp + pe_ltp
        current_time = datetime.now()
        vwap_data.append((current_time, straddle_price))

        # Clean old data older than 1 minute
        one_min_ago = current_time - timedelta(minutes=VWAP_WINDOW_MINUTES)
        vwap_data = [(ts, price) for ts, price in vwap_data if ts >= one_min_ago]

        # Step 4: Compute VWAP
        VWAP = calculate_vwap(vwap_data)
        if VWAP is None:
            print("⚠️ Waiting for enough data to compute VWAP.")
            time.sleep(POLL_INTERVAL_SECONDS)
            continue

        print(f"[{current_time.strftime('%H:%M:%S')}] Spot: {spot_price:.2f} | ATM: {atm_strike} | Straddle: {straddle_price:.2f} | VWAP(1min): {VWAP:.2f}")

        # Step 5: Trade Logic – Only act on position change
        if straddle_price > VWAP and (current_position != 'LONG' and current_position != 'SHORT'):
            # Optional: Add logic here to exit SHORT before going LONG
            api.place_order(buy_or_sell='B', product_type='I', exchange='NFO',
                            tradingsymbol=atm_ce, quantity=QTY, discloseqty=0,
                            price_type='MKT', price=0, trigger_price=None,
                            retention='DAY', remarks='BuyATMCE')
            api.place_order(buy_or_sell='B', product_type='I', exchange='NFO',
                            tradingsymbol=atm_pe, quantity=QTY, discloseqty=0,
                            price_type='MKT', price=0, trigger_price=None,
                            retention='DAY', remarks='BuyATMPE')
            print("✅ LONG straddle placed.")
            current_position = 'LONG'
        elif straddle_price > VWAP and (current_position != 'LONG' and current_position == 'SHORT'):
            # Optional: Add logic here to exit SHORT before going LONG
            api.place_order(buy_or_sell='B', product_type='I', exchange='NFO',
                            tradingsymbol=atm_ce, quantity=75, discloseqty=0,
                            price_type='MKT', price=0, trigger_price=None,
                            retention='DAY', remarks='BuyATMCE')
            api.place_order(buy_or_sell='B', product_type='I', exchange='NFO',
                            tradingsymbol=atm_pe, quantity=75, discloseqty=0,
                            price_type='MKT', price=0, trigger_price=None,
                            retention='DAY', remarks='BuyATMPE')
            print("✅ LONG straddle placed.")
            current_position = 'LONG'

        elif straddle_price < VWAP and (current_position == 'LONG' and current_position != 'SHORT'):
            # Optional: Add logic here to exit SHORT before going LONG
            api.place_order(buy_or_sell='S', product_type='I', exchange='NFO',
                            tradingsymbol=atm_ce, quantity=75, discloseqty=0,
                            price_type='MKT', price=0, trigger_price=None,
                            retention='DAY', remarks='BuyATMCE')
            api.place_order(buy_or_sell='S', product_type='I', exchange='NFO',
                            tradingsymbol=atm_pe, quantity=75, discloseqty=0,
                            price_type='MKT', price=0, trigger_price=None,
                            retention='DAY', remarks='BuyATMPE')
            print("✅ LONG straddle placed.")
            current_position = 'LONG'
        elif straddle_price < VWAP and (current_position != 'LONG' and current_position != 'SHORT'):
            # Optional: Add logic here to exit LONG before going SHORT
            api.place_order(buy_or_sell='S', product_type='I', exchange='NFO',
                            tradingsymbol=atm_ce, quantity=QTY, discloseqty=0,
                            price_type='MKT', price=0, trigger_price=None,
                            retention='DAY', remarks='SellATMCE')
            api.place_order(buy_or_sell='S', product_type='I', exchange='NFO',
                            tradingsymbol=atm_pe, quantity=QTY, discloseqty=0,
                            price_type='MKT', price=0, trigger_price=None,
                            retention='DAY', remarks='SellATMPE')
            print("✅ SHORT straddle placed.")
            current_position = 'SHORT'

        else:
            print("⏸ No position change. No order placed.")

        time.sleep(POLL_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print("🛑 KeyboardInterrupt received. Exiting strategy.")
        break
    except Exception as e:
        print(f"❌ Unhandled error: {e}")
        time.sleep(POLL_INTERVAL_SECONDS)
