import logging, pyotp
from NorenRestApiPy.NorenApi import NorenApi
from straddle_strategy import run_strategy

logging.basicConfig(level=logging.DEBUG)

class ShoonyaApiPy(NorenApi):
    def __init__(self):
        super().__init__(
            host='https://api.shoonya.com/NorenWClientTP/',
            websocket='wss://api.shoonya.com/NorenWSTP/'
        )

# Initialize API
api = ShoonyaApiPy()

# Generate OTP
token = "ZI5ZAX3S7352XNT7Y4775BI5SP57V32J"
otp = pyotp.TOTP(token).now()

# Login credentials
user        = 'FN100750'
u_pwd       = 'Adib$1985'
factor2     = otp
vc          = 'FN100750_U'
app_key     = '69cfd90bfff4fa135af8f2e7df2d1d6d'
imei        = 'abc1234'

# Login
ret = api.login(userid=user, password=u_pwd, twoFA=factor2, vendor_code=vc,
                api_secret=app_key, imei=imei)

if ret is None:
    print("Login failed! Please check credentials / OTP.")
    exit()
else:
    print("Login success!")

import pandas as pd
import numpy as np
import requests


print("All imports working!")

# Now run the strategy
#run_strategy(api, interval="5", lookback=50, ema_period=9)
