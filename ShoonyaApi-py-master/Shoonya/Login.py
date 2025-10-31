import datetime
import logging
import re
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

scripname_TV = 'NIFTY251028P26200'
scripname_TV_shoonya = tv_to_shoonya(scripname_TV)
print(f"Shoonya format: {scripname_TV_shoonya}")

# Example using ShoonyaApi-py
exch = 'NFO'
# searchtext = 'NIFTY23OCT25P26000'
result = api.searchscrip(exchange=exch, searchtext=scripname_TV_shoonya)
if result:
    for scrip in result['values']:
        print(f"{scrip['tsym']}: {scrip['token']}")



# a = api.get_limits()
# print(a)

def on_tick(tick_data):
    ltp = tick_data.get('lp')
    symbol = 'NIFTY19JUN25C24600'
    print(f"LTP for {symbol}: {ltp}")
    
api.start_websocket(order_update_callback=None, subscribe_callback=on_tick)
# #NFO,50993,75,NIFTY,NIFTY19JUN25C24600,19-JUN-2025,OPTIDX,CE,24600,0.05,
# #symbol = 'NIFTY24JUN24600CE- '
# api.subscribe('NFO|50993)')
api.place_order(buy_or_sell='B', product_type='M',
                exchange='BFO', tradingsymbol='SENSEX2571583000PE',
                quantity=20, discloseqty=0,
                price_type='MKT', price=0,
                trigger_price=None, retention='DAY', remarks='SellCE')

