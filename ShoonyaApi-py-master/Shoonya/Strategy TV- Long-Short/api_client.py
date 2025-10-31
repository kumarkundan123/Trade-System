import logging
from NorenRestApiPy.NorenApi import NorenApi

class ShoonyaApiWrapper(NorenApi):
    def __init__(self):
        super().__init__('https://api.shoonya.com/NorenWClientTP/', 'wss://api.shoonya.com/NorenWSTP/')
        self.logged_in = False

    def login(self, userid, password, vendor_code, api_secret, imei, token):
        import pyotp
        otp = pyotp.TOTP(token).now()
        try:
            self.logged_in = super().login(
                userid=userid,
                password=password,
                twoFA=otp,
                vendor_code=vendor_code,
                api_secret=api_secret,
                imei=imei
            )
        except Exception as e:
            logging.exception("Login failed: %s", e)
            self.logged_in = False
        return self.logged_in

def get_api():
    return ShoonyaApiWrapper()
