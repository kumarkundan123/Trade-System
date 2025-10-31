import logging
import threading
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
u_pwd       = 'Adib$1985'
factor2     =  otp
vc          = 'FN100750_U'
app_key     = '69cfd90bfff4fa135af8f2e7df2d1d6d'
imei        = 'abc1234'

ret = api.login(userid=user, password=u_pwd, twoFA=factor2, vendor_code=vc, api_secret=app_key, imei=imei)

from NorenRestApiPy.NorenApi import NorenApi
import time
import logging

# --- Setup basic logging ---
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("ShoonyaWS")

# --- Your constants ---
DEFAULT_EXCHANGE = "NFO"
SYMBOL = "NIFTY04NOV25P26000"


# --- Define the callback that receives ticks ---
def on_tick(tick_data):
    """
    This function gets called automatically
    whenever Shoonya WebSocket sends an update.
    """
    try:
        token = tick_data.get("tk")       # Token ID
        ltp = tick_data.get("lp")         # Last traded price
        volume = tick_data.get("v")       # Volume
        percent_change = tick_data.get("pc")  # Percent change
        bid = tick_data.get("bp1")        # Best bid
        ask = tick_data.get("sp1")        # Best ask

        logger.info(
            f"Tick Update | Token: {token} | LTP: {ltp} | Bid: {bid} | Ask: {ask} | Chg%: {percent_change} | Vol: {volume}"
        )
    except Exception as e:
        logger.error(f"Error processing tick: {e}")

# --- Start WebSocket and subscribe to a symbol ---
def start_live_feed_1():
    print("Starting live feed...")

ws_ready_event = threading.Event()

def start_live_feed():
    # Start WebSocket first
    api.start_websocket(order_update_callback=None, subscribe_callback=on_tick)
    time.sleep(2)  # Allow connection to stabilize

# Wait until feed_stop or stale detection
    feed_last_global_tick = None
    start_wait = time.time()
    # Wait STABLE_WAIT seconds for first tick
    got = ws_ready_event.wait(timeout=15)
    if not got:
        logger.warning("WebSocket did not produce first tick within %.1fs.", 15)

    # Search for instrument token
    res = api.searchscrip(exchange='NFO', searchtext='NIFTY04NOV25P26000')
    if not res or "values" not in res:
        logger.error("Failed to fetch token for %s", SYMBOL)
        return

    token = res["values"][0]["token"]
    logger.info(f"Subscribing to {SYMBOL} | Token: {token}")
    # token = 47676
    # Subscribe properly
    api.subscribe(f"{DEFAULT_EXCHANGE}|{token}")

    # Keep the process alive to continue receiving ticks
    while True:
        time.sleep(1)

def start_feed_thread():
    global feed_thread
    if feed_thread and feed_thread.is_alive():
        logger.info("Feed thread already running.")
        return
   
    feed_thread = threading.Thread(target=start_live_feed, daemon=True)
    feed_thread.start()
    logger.info("Feed thread started.")
# --- Run it ---
if __name__ == "__main__":
    # Assuming 'api' is already logged in
    start_live_feed()
    start_live_feed_1()
