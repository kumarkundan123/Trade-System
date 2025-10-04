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



#a = api.get_limits()
# print(a)

# def on_tick(tick_data):
#     ltp = tick_data.get('lp')
#     symbol = 'SENSEX2572982200CE'
#     print(f"LTP for {symbol}: {ltp}")
    
# api.start_websocket(order_update_callback=None, subscribe_callback=on_tick)

# #NFO,50993,75,NIFTY,NIFTY19JUN25C24600,19-JUN-2025,OPTIDX,CE,24600,0.05,
# #symbol = 'NIFTY24JUN24600CE- '
#api.subscribe('NFO|50993)')
# api.place_order(buy_or_sell='S', product_type='I',
#                 exchange='NFO', tradingsymbol='NIFTY14AUG25P24700',
#                 quantity=75, discloseqty=0,
#                 price_type='MKT', price=0,
#                 trigger_price=None, retention='DAY', remarks='SellCE')


import datetime
import time

# Target time to place order
target_time = datetime.time(9, 15, 0)  # 9:15 AM sharp

api.place_order(buy_or_sell='S', product_type='M',
                 exchange='NFO', tradingsymbol='NIFTY14AUG25C24400',
                 quantity=75, discloseqty=0,
                 price_type='MKT', price=0,
                 trigger_price=None, retention='DAY', remarks='SellCE')

# api.place_order(buy_or_sell='B', product_type='M',
#                 exchange='BFO', tradingsymbol='SENSEX2572982200PE',
#                 quantity=20, discloseqty=0,
#                 price_type='MKT', price=0,
#                 trigger_price=None, retention='DAY', remarks='SellCE')