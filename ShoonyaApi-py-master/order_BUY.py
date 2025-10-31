import datetime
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
u_pwd       = 'Adib$1985'
factor2     =  otp
vc          = 'FN100750_U'
app_key     = '69cfd90bfff4fa135af8f2e7df2d1d6d'
imei        = 'abc1234'

ret = api.login(userid=user, password=u_pwd, twoFA=factor2, vendor_code=vc, api_secret=app_key, imei=imei)



#a = api.get_limits()
# print(a)

# res = api.searchscrip(exchange='NFO',searchtext='NIFTY04NOV25C25900')
# print(res)
# if res and isinstance(res, dict) and res.get("values"):
#     token = res["values"][0].get("token")
# api.subscribe('NFO|%d',token )
# def on_tick(tick_data):
#     ltp = tick_data.get('lp')
#     symbol = 'NIFTY04NOV25C25900'
#     print(f"LTP for {symbol}: {ltp}")
    
# api.start_websocket(order_update_callback=None, subscribe_callback=on_tick)


# Search for the scrip
# Search for the scrip
from NorenRestApiPy.NorenApi import NorenApi
import time

# Assuming you’ve already logged in and have `api` object ready

# 1️⃣ Define your callback first
def on_tick(tick_data):
    symbol = tick_data.get('tk')  # token
    ltp = tick_data.get('lp')     # last traded price
    print(f"Tick Update => Token: {symbol}, LTP: {ltp}")


# 2️⃣ Start websocket BEFORE subscribing
# api.start_websocket(order_update_callback=None, subscribe_callback=on_tick)

# # Give it a short moment to connect
# time.sleep(2)





import json
feed_opened = False

feedJson = {}
def event_handler_feed_update(tick_data):
    if 'lp' in tick_data and 'tk' in tick_data and 'oi'in tick_data and 'ts'in tick_data and 'poi'in tick_data:
        timest = datetime.fromtimestamp(int(tick_data['ft'])).isoformat()
        feedJson = {'ltp' : float(tick_data['lp']), 'openi':float(tick_data['oi']),'Tsym':str(tick_data['ts']), 'pdopeni':str(tick_data['poi'])}  
def event_handler_order_update(order_update):
    print(f"order feed {order_update}")    
def open_callback():
    global feed_opened
    feed_opened = True


api.start_websocket( order_update_callback=event_handler_order_update,
                     subscribe_callback=event_handler_feed_update, 
                     socket_open_callback=open_callback)

while(feed_opened==False):
    pass

# 3️⃣ Search for your instrument
res = api.searchscrip(exchange='NFO', searchtext='NIFTY04NOV25C25900')
print(res)

if res and isinstance(res, dict) and res.get("values"):
    token = res["values"][0].get("token")
    symbol = res["values"][0].get("symbol", "NIFTY04NOV25C25900")

    # ✅ Subscribe properly
    api.subscribe(f'NFO|{token}')
    print(f"Subscribed to {symbol} (token: {token})")

else:
    print("Failed to fetch token or invalid response.")

# #NFO,50993,75,NIFTY,NIFTY19JUN25C24600,19-JUN-2025,OPTIDX,CE,24600,0.05,
# #symbol = 'NIFTY24JUN24600CE- '
#api.subscribe('NFO|50993)')
# api.place_order(buy_or_sell='S', product_type='I',
#                 exchange='BFO', tradingsymbol='SENSEX2571582000CE',
#                 quantity=20, discloseqty=0,
#                 price_type='MKT', price=0,
#                 trigger_price=None, retention='DAY', remarks='SellCE')

# api.place_order(buy_or_sell='B', product_type='M',
#                  exchange='BFO', tradingsymbol='SENSEX2572982200CE',
#                  quantity=20, discloseqty=0,
#                  price_type='MKT', price=0,
#                  trigger_price=None, retention='DAY', remarks='SellCE')

# api.place_order(buy_or_sell='B', product_type='M',
#                 exchange='BFO', tradingsymbol='SENSEX2572982200PE',
#                 quantity=20, discloseqty=0,
#                 price_type='MKT', price=0,
#                 trigger_price=None, retention='DAY', remarks='SellCE')