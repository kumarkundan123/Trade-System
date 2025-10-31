import logging
import pyotp
from NorenRestApiPy.NorenApi import NorenApi
from flask import Flask, request, jsonify
import queue
import threading
import time


logging.basicConfig(level=logging.DEBUG)

app = Flask(__name__)

# CLASS DEFINITION
class ShoonyaApiPy(NorenApi):
    def __init__(self):
        super().__init__(host='https://api.shoonya.com/NorenWClientTP/',
                         websocket='wss://api.shoonya.com/NorenWSTP/')
        global api
        api = self

# WEBHOOK ROUTE
@app.route('/webhook', methods=['POST'])
def webhook():
    data = request.json
    print("📩 Received alert:", data)

    # Step 1: Login to Shoonya
    api = ShoonyaApiPy()
    try:
        token = "ZI5ZAX3S7352XNT7Y4775BI5SP57V32J"
        otp = pyotp.TOTP(token).now()
        user = 'FN100750'
        u_pwd = 'Adib$1985'
        factor2 = otp
        vc = 'FN100750_U'
        app_key = '69cfd90bfff4fa135af8f2e7df2d1d6d'
        imei = 'abc1234'

        ret = api.login(userid=user, password=u_pwd, twoFA=factor2,
                        vendor_code=vc, api_secret=app_key, imei=imei)

        if not ret:
            print("❌ Login failed!")
            return jsonify({"status": "Login Failed"})

    except Exception as e:
        print(f"❌ Login error: {e}")
        return jsonify({"status": "Login Error", "error": str(e)})

    # Step 2: Set default values
    tradesymbol = 'NIFTY14AUG25P24800'  # Ideally pass from data!
    signal = data.get("signal")
    Type = data.get("Type")  # Default to CE if not provided
    if Type == "CALL":
        tradesymbol = 'NIFTY14AUG25C24400'
                        

    qty = 75
    ExistingLongOrShort = "NONE"

    # Step 3: Fetch positions safely
    try:
        positions = api.get_positions() or []
        for pos in positions:
            if pos.get('tsym') == tradesymbol:
                net_qty = int(pos.get('netqty', 0))
                if net_qty > 0:
                    ExistingLongOrShort = "LONG"
                elif net_qty < 0:
                    ExistingLongOrShort = "SHORT"
                break
    except Exception as e:
        print(f"❌ Error fetching positions: {e}")
        return jsonify({"status": "Error Fetching Positions", "error": str(e)})

    order_queue = queue.Queue()
    def worker():
        while True:
            params = order_queue.get()
            if params is None:
                break
        try:
            res = api.place_order(**params)
            print("Order executed:", res)
        except Exception as e:
            print("Error placing order:", e)
        order_queue.task_done()

# Start worker thread
    threading.Thread(target=worker, daemon=True).start()

    # This will be called by TradingView alert webhook
    def tradingview_alert_handler(order_params):
        order_queue.put(order_params)

    # Step 4: Handle buy/sell signals
    try:
        if signal == "BUY":
            # Closing SHORT? Double the qty
            if ExistingLongOrShort == "SHORT":
                qty = 150

            order_resp = api.place_order(
                buy_or_sell='B',
                product_type='M',
                exchange='NFO',
                tradingsymbol=tradesymbol,
                quantity=qty,
                discloseqty=0,
                price_type='MKT',
                price=0,
                trigger_price=None,
                retention='DAY',
                remarks='BuyCE'
            )
            print("✅ BUY Order Placed:", order_resp)
            return jsonify({"status": "BUY Order Placed", "order": order_resp})

        elif signal == "SELL":
            if ExistingLongOrShort == "LONG":
                qty = 150

            order_resp = api.place_order(
                buy_or_sell='S',
                product_type='M',
                exchange='NFO',
                tradingsymbol=tradesymbol,
                quantity=qty,
                discloseqty=0,
                price_type='MKT',
                price=0,
                trigger_price=None,
                retention='DAY',
                remarks='SellCE'
            )
            print("✅ SELL Order Placed:", order_resp)
            return jsonify({"status": "SELL Order Placed", "order": order_resp})

        else:
            print("⚠️ No valid signal received.")
            return jsonify({"status": "No Valid Signal"})

    except Exception as e:
        print(f"❌ Order Error: {e}")
        return jsonify({"status": "Order Failed", "error": str(e)})

# FLASK ENTRYPOINT
if __name__ == '__main__':
    app.run(port=5000)
