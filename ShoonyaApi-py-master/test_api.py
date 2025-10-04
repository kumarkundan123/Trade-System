import websocket
import json
import threading
import time
from NorenRestApiPy.NorenApi import NorenApi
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
token1 = "ZI5ZAX3S7352XNT7Y4775BI5SP57V32J"

otp = pyotp.TOTP(token1).now()

user        = 'FN100750'
u_pwd       = 'Adib#1985'
factor2     =  otp
vc          = 'FN100750_U'
app_key     = '69cfd90bfff4fa135af8f2e7df2d1d6d'
imei        = 'abc1234'

ret = api.login(userid=user, password=u_pwd, twoFA=factor2, vendor_code=vc, api_secret=app_key, imei=imei)





# Login
# api.set_session(user, u_pwd, factor2)

# Globals
symbol = 'NIFTY26JUN25C25200'
exchange = 'NFO'
token = '62407'  # Replace with correct token from searchScrip or MW list
paper_positions = []

# Get Token for the symbol
# scrip_info = api.searchscrip(exchange, symbol)
# TOKEN = scrip_info['token']

# Store paper trades
paper_positions = []

# ========== WebSocket Handler ==========
def on_open(ws):
    logging.info("WebSocket Opened.")
    # Subscribe to the instrument
    sub_req = {
        "t": "t",  # type = subscribe
        "k": f"{exchange}|{token}"
    }
    ws.send(json.dumps(sub_req))
    logging.info("Subscribed to:", sub_req)

def on_message(ws, message):
    global paper_positions
    data = json.loads(message)
    if 'lp' not in data:
        return

    ltp = float(data['lp'])
    print(f"LTP: ₹{ltp}")

    # Simple strategy
    if ltp > 100 and not any(p['type'] == 'BUY' for p in paper_positions):
        print(f"[Paper BUY] at ₹{ltp}")
        paper_positions.append({'type': 'BUY', 'price': ltp, 'time': time.strftime('%H:%M:%S')})

    elif ltp < 90 and not any(p['type'] == 'SELL' for p in paper_positions):
        print(f"[Paper SELL] at ₹{ltp}")
        paper_positions.append({'type': 'SELL', 'price': ltp, 'time': time.strftime('%H:%M:%S')})

    print("Positions:", paper_positions)

def on_error(ws, error):
    print("WebSocket Error:", error)

def on_error(ws, error):
    print("WebSocket Error:", error)