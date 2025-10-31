import logging
import queue
import threading
import time
from flask import Flask, request, jsonify
from api_client import get_api
from utils import parse_payload
import pyotp

TRAILING_SL_POINTS = 12
POLL_INTERVAL_SECONDS = 5

app = Flask(__name__)
logging.basicConfig(level=logging.INFO)

api = get_api()
order_queue = queue.Queue()
active_trades = {}
active_trades_lock = threading.Lock()

def worker():
    while True:
        params = order_queue.get()
        if params is None:
            break
        try:
            logging.info("Placing order: %s", params)
            resp = api.place_order(**params)
            logging.info("Order response: %s", resp)
        except Exception as e:
            logging.exception("Order placement error: %s", e)
        order_queue.task_done()

threading.Thread(target=worker, daemon=True).start()

def enqueue_order(params):
    order_queue.put(params)

# ------------------ POSITION HELPER ------------------
def get_position_side(tradesymbol):
    try:
        positions = api.get_positions() or []
        for pos in positions:
            if pos.get("tsym") == tradesymbol:
                qty = int(pos.get("netqty", 0))
                return "LONG" if qty > 0 else "SHORT" if qty < 0 else "NONE"
    except Exception as e:
        logging.exception("get_position_side error: %s", e)
    return "NONE"

# ------------------ ACTIVE TRADE REGISTRATION ------------------
def register_active_trade(tradesymbol, side, entry_price, qty, underlying, reentry_attempts=-1, expiry_ddmmmyy=None):
    with active_trades_lock:
        active_trades[tradesymbol] = {
            "side": side,
            "entry_price": float(entry_price),
            "qty": qty,
            "peak_price": float(entry_price),
            "stop_price": (float(entry_price) - TRAILING_SL_POINTS) if side=="LONG" else (float(entry_price)+TRAILING_SL_POINTS),
            "active": True,
            "reentry_attempts_left": reentry_attempts,
            "reentry_target": float(entry_price),
            "underlying": underlying,
            "expiry_ddmmmyy": expiry_ddmmmyy,
            "last_known_price": float(entry_price)
        }

# ------------------ SIGNAL PROCESSING ------------------

# ret = api.login(userid=user, password=u_pwd, twoFA=factor2,
#                 vendor_code=vc, api_secret=app_key, imei=imei)

def process_signal(payload):
    if not api.logged_in:
        token = "ZI5ZAX3S7352XNT7Y4775BI5SP57V32J"
        # otp = pyotp.TOTP(token).now()
        user = 'FN100750'
        u_pwd = 'Adib$1985'
        # factor2 = otp
        vc = 'FN100750_U'
        app_key = '69cfd90bfff4fa135af8f2e7df2d1d6d'
        imei = 'abc1234'
        if not api.login(userid=user, password=u_pwd, vendor_code=vc, api_secret=app_key, imei=imei,token=token):
            return {"status":"Login failed"},500
    try:
        data = parse_payload(payload)
    except ValueError as ve:
        return {"status": str(ve)}, 400

    tsym = data["tradesymbol"]
    side_in = data["side"]
    qty = data["qty"]
    expiry_ddmmmyy = data["expiry_ddmmmyy"]
    underlying = data["underlying"]
    underlying_ltp = data["underlying_ltp"]
    reentry_attempts = data["reentry_attempts"]

    current_side = get_position_side(tsym)
    desired_buy_or_sell = 'B' if side_in == "LONG" else 'S'

    # Helper
    def register_trade():
        register_active_trade(tsym, side_in, underlying_ltp, qty, underlying, reentry_attempts, expiry_ddmmmyy)

    # No position
    if current_side == "NONE":
        logging.info("Opening new %s %s qty %s", side_in, tsym, qty)
        enqueue_order({
            'buy_or_sell': desired_buy_or_sell,
            'product_type':'M',
            'exchange':'NFO',
            'tradingsymbol':tsym,
            'quantity': qty,
            'discloseqty': 0,
            'price_type':'MKT',
            'price':0,
            'trigger_price': None,
            'retention':'DAY',
            'remarks':'NEW_'+side_in
        })
        register_trade()
        return {"status":"Opened new "+side_in+"; order queued"},200

    # Reverse position
    if current_side != side_in:
        logging.info("%s present on %s. Reversing to %s qty %s", current_side, tsym, side_in, qty*2)
        enqueue_order({
            'buy_or_sell': desired_buy_or_sell,
            'product_type':'M',
            'exchange':'NFO',
            'tradingsymbol':tsym,
            'quantity': qty*2,
            'discloseqty':0,
            'price_type':'MKT',
            'price':0,
            'trigger_price':None,
            'retention':'DAY',
            'remarks':'REVERSE_TO_'+side_in
        })
        register_trade()
        return {"status":"Reversed "+current_side+" -> "+side_in+"; order queued"},200

    logging.info("Already %s on %s; ignoring", current_side, tsym)
    return {"status":"Already "+current_side+", no action"},200

# ------------------ FLASK WEBHOOK ------------------
@app.route('/webhook', methods=['POST'])
def webhook():
    data = request.json
    if not data:
        return jsonify({"status":"No data received"}),400
    result,status_code = process_signal(data)
    return jsonify(result),status_code

# ------------------ RUN ------------------
if __name__=="__main__":
    app.run(port=8000)
