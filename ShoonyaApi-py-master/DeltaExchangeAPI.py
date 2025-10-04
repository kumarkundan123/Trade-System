from Cred import *
import time, hashlib, hmac, requests, json

def generate_signature(secret, msg: str):
    return hmac.new(secret.encode(), msg.encode(), hashlib.sha256).hexdigest()

method = "POST"
timestamp = str(int(time.time()))
base_url = "https://api.india.delta.exchange"              #"https://testnet-api.delta.exchange"   # <-- change to india.delta.exchange for live
path = "/v2/orders/bracket"
url = base_url + path

body_dict = {
    "product_id": 86667,               # check valid ID
    "size": 0.01,                      # position size
    "side": "buy",                     # or "sell"
    "order_type": "market_order",      # parent order
    "stop_loss_order": {
        "order_type": "market_order",
        "stop_price": "1600"
    },
    "take_profit_order": {
        "order_type": "market_order",
        "stop_price": "100"
    },
    "bracket_stop_trigger_method": "last_traded_price"
}

body = json.dumps(body_dict)

signature_data = method + timestamp + path + body
signature = generate_signature(api_secret, signature_data)

headers = {
    "api-key": api_key,
    "timestamp": timestamp,
    "signature": signature,
    "Content-Type": "application/json"
}

resp = requests.post(url, headers=headers, data=body)

print("Status:", resp.status_code)
print("Response:", resp.text)
