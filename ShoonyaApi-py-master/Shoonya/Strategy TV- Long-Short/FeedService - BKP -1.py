import logging
import threading
import pyotp
from NorenRestApiPy.NorenApi import  NorenApi
from NorenRestApiPy.NorenApi import NorenApi
import time

# logging.basicConfig(level=logging.DEBUG)
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(message)s")
logger = logging.getLogger("TradeSync")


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

    except Exception as e:
        print(f"Error processing tick: {e}")

# --- Configure logger once ---
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler()]  # logs to console
)
logger = logging.getLogger(__name__)

# --- Dummy placeholders for testing ---
class DummyAPI:
    def start_websocket(self, order_update_callback=None, subscribe_callback=None):
        logger.info("✅ WebSocket started (simulated)")

    def searchscrip(self, exchange, searchtext):
        logger.info(f"🔍 Searching scrip: {searchtext} on {exchange}")
        return {"values": [{"token": 12345}]}

    def subscribe(self, token):
        logger.info(f"📡 Subscribed to token: {token}")

api = DummyAPI()
DEFAULT_EXCHANGE = "NFO"

def on_tick(tick):
    logger.info(f"Tick received: {tick}")

# --- Live feed function ---
def start_live_feed():
    try:
        logger.info("🚀 Starting live feed...")
        api.start_websocket(order_update_callback=None, subscribe_callback=on_tick)
        time.sleep(2)  # allow connection to stabilize

        res = api.searchscrip(exchange='NFO', searchtext='NIFTY04NOV25P26000')
        if not res or "values" not in res or not res["values"]:
            logger.error("❌ Failed to fetch token")
            return

        token = res["values"][0]["token"]
        api.subscribe(f"{DEFAULT_EXCHANGE}|{token}")
        logger.info(f"✅ Feed subscribed successfully: {token}")

        # Run for 10 seconds in test mode
        start_time = time.time()
        while time.time() - start_time < 10:
            time.sleep(1)
            logger.info("📈 Waiting for ticks...")

        logger.info("🛑 Feed loop ended (test mode).")

    except Exception as e:
        logger.exception("⚠️ Feed crashed:")

# --- Test it ---
if __name__ == "__main__":
    feed_thread = threading.Thread(target=start_live_feed, daemon=True)
    feed_thread.start()
    feed_thread.join()
