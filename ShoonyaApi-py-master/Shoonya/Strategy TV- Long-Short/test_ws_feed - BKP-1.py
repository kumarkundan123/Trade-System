# test_ws_feed.py
import websocket

import time
import logging

import logging

import pyotp
from NorenRestApiPy.NorenApi import  NorenApi
logging.basicConfig(level=logging.DEBUG)
from utils import tv_to_shoonya 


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

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.DEBUG)
# api = get_api()  # use same api client you use in production


feed_opened = False

def event_handler_feed_update(tick_data):
    # tick_data may be a dict or list depending on your api wrapper; print raw for debugging
    logger.info("FEED UPDATE: %s", tick_data)

def event_handler_order_update(msg):
    logger.info("ORDER UPDATE: %s", msg)

def open_callback():
    global feed_opened
    feed_opened = True
    logger.info("WebSocket OPEN callback triggered")

# Start websocket using api wrapper (preferred, documented method)
try:
    api.start_websocket(
        order_update_callback=event_handler_order_update,
        subscribe_callback=event_handler_feed_update,
        socket_open_callback=open_callback
    )
except Exception as e:
    logger.exception("api.start_websocket failed: %s", e)
    raise

# wait for open
logger.info("Waiting for websocket to open...")
waited = 0
while not feed_opened and waited < 10:
    time.sleep(0.2)
    waited += 0.2

if not feed_opened:
    logger.error("WebSocket did not open within 10s - check connectivity / credentials")
    raise SystemExit(1)


# Resolve token for a sample trading view -> shoonya tsym
tv_symbol = "NIFTY251028P26200"  # replace with symbol you want to test
scripname_TV_shoonya = tv_to_shoonya(tv_symbol)

res = api.searchscrip(exchange="NFO", searchtext=scripname_TV_shoonya)
if not res or "values" not in res or len(res["values"]) == 0:
    logger.error("searchscrip could not find token for %s", tv_symbol)
    raise SystemExit(1)

# Print found scrips and tokens
for s in res["values"]:
    logger.info("Found scrip: tsym=%s token=%s", s.get("tsym"), s.get("token"))

# Choose the first token and subscribe using official api.subscribe("EXCHANGE|TOKEN")
token = res["values"][0]["token"]
sub_key = f"NFO|{token}"
logger.info("Subscribing %s", sub_key)
api.subscribe(sub_key)

# Let it run for some time and collect ticks
logger.info("Listening to feed for 30 seconds...")
start = time.time()
while time.time() - start < 30:
    time.sleep(0.5)

logger.info("Test done — calling api.stop_websocket() if available")
try:
    if hasattr(api, "stop_websocket"):
        api.stop_websocket()
except Exception:
    logger.exception("stop_websocket failed")
