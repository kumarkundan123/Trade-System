import logging, pyotp, queue, threading
from flask import Flask, request, jsonify
from NorenRestApiPy.NorenApi import NorenApi

logging.basicConfig(level=logging.DEBUG)
app = Flask(__name__)

CALL_TradingSymbol = "NIFTY09SEP25C24500"
PUT_TradingSymbol = "NIFTY09SEP25P24800"
# ===== Shoonya API Setup =====
class ShoonyaApiPy(NorenApi):
    def __init__(self):
        super().__init__('https://api.shoonya.com/NorenWClientTP/', 'wss://api.shoonya.com/NorenWSTP/')

api = ShoonyaApiPy()

# ===== Credentials =====
CREDENTIALS = {
    "userid": "FN100750",
    "password": "Adib#1985",
    "vendor_code": "FN100750_U",
    "api_secret": "69cfd90bfff4fa135af8f2e7df2d1d6d",
    "imei": "abc1234",
    "token": "ZI5ZAX3S7352XNT7Y4775BI5SP57V32J"
}

# ===== Worker Queue =====
order_queue = queue.Queue()

def worker():
    while True:
        params = order_queue.get()
        if params is None: break
        try:
            print("📤 Executing:", params)
            print("✅ Response:", api.place_order(**params))
        except Exception as e:
            print("❌ Order Error:", e)
        order_queue.task_done()

threading.Thread(target=worker, daemon=True).start()

def enqueue_order(params):
    order_queue.put(params)

# ===== Login Helper =====
def login():
    otp = pyotp.TOTP(CREDENTIALS["token"]).now()
    return api.login(
        userid=CREDENTIALS["userid"], password=CREDENTIALS["password"],
        twoFA=otp, vendor_code=CREDENTIALS["vendor_code"],
        api_secret=CREDENTIALS["api_secret"], imei=CREDENTIALS["imei"]
    )

# ===== Position Check =====
def get_position_side(tradesymbol):
    try:
        for pos in api.get_positions() or []:
            if pos.get("tsym") == tradesymbol:
                qty = int(pos.get("netqty", 0))
                return "LONG" if qty > 0 else "SHORT" if qty < 0 else "NONE"
    except Exception as e:
        print("❌ Position fetch error:", e)
    return "NONE"

# ===== Webhook =====
@app.route('/webhook', methods=['POST'])
def webhook():
    data = request.json
    if not data:
        return jsonify({"status": "No data received"}), 400 # Check if data is empty    
    print("Received:", data)  # This shows in your console/log

# Always return a valid response
    # return jsonify({
    #     "status": "success",
    #     "received": data
    # }), 200


    if not login():
        return jsonify({"status": "Login Failed"})

    #return jsonify({"status": "Login Successful"})

    tradesymbol = ""

    if data.get("Type") == "CALL":
        tradesymbol = CALL_TradingSymbol
    elif data.get("Type") == "PUT":
        tradesymbol = PUT_TradingSymbol


    signal = data.get("signal")
    qty = 75

    side = get_position_side(tradesymbol)
    if (signal, side) in [("BUY", "SHORT"), ("SELL", "LONG")]:
        qty *= 2

    if signal in ["BUY", "SELL"]:
        enqueue_order({
            'buy_or_sell': 'B' if signal == "BUY" else 'S',
            'product_type': 'M', 'exchange': 'NFO', 'tradingsymbol': tradesymbol,
            'quantity': qty, 'discloseqty': 0, 'price_type': 'MKT',
            'price': 0, 'trigger_price': None, 'retention': 'DAY',
            'remarks': f'{signal}CEPE'
        })
        return jsonify({"status": f"{signal} Order Queued"})
    return jsonify({"status": "No Valid Signal"})

# ===== Run =====
if __name__ == '__main__':
    app.run(port=5000)
