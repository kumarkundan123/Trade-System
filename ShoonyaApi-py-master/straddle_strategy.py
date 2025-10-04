import pandas as pd
from option_list import PREMIUM_CALLS, PREMIUM_PUTS, HEDGE_CALLS, HEDGE_PUTS, LOT_SIZE
import datetime

# ========== Utility Functions ==========

def fetch_data(api, symbol, interval="5", lookback=50):
    endtime = datetime.datetime.now()
    starttime = endtime - datetime.timedelta(minutes=lookback * int(interval))
    df = api.get_time_price_series(exchange="NFO",
                                   token=symbol.split("|")[1],
                                   interval=interval,
                                   starttime=starttime.strftime("%Y-%m-%d %H:%M:%S"),
                                   endtime=endtime.strftime("%Y-%m-%d %H:%M:%S"))
    return pd.DataFrame(df)



def typical_price(df):
    """Calculate typical price = (H+L+C)/3"""
    return (df["high"].iloc[-1] + df["low"].iloc[-1] + df["close"].iloc[-1]) / 3


def place_leg_entry(api, leg_type="CALL"):
    """Enter a specific leg with hedge"""
    if leg_type == "CALL":
        for call in PREMIUM_CALLS:
            api.place_order(symbol=call["symbol"], buy_or_sell="SELL", product_type="NRML",
                            quantity=LOT_SIZE, price_type="MKT")
        for hedge in HEDGE_CALLS:
            api.place_order(symbol=hedge["symbol"], buy_or_sell="BUY", product_type="NRML",
                            quantity=LOT_SIZE, price_type="MKT")

    elif leg_type == "PUT":
        for put in PREMIUM_PUTS:
            api.place_order(symbol=put["symbol"], buy_or_sell="SELL", product_type="NRML",
                            quantity=LOT_SIZE, price_type="MKT")
        for hedge in HEDGE_PUTS:
            api.place_order(symbol=hedge["symbol"], buy_or_sell="BUY", product_type="NRML",
                            quantity=LOT_SIZE, price_type="MKT")


def place_leg_exit(api, leg_type="CALL"):
    """Exit a specific leg"""
    if leg_type == "CALL":
        for call in PREMIUM_CALLS:
            api.place_order(symbol=call["symbol"], buy_or_sell="BUY", product_type="NRML",
                            quantity=LOT_SIZE, price_type="MKT")
        for hedge in HEDGE_CALLS:
            api.place_order(symbol=hedge["symbol"], buy_or_sell="SELL", product_type="NRML",
                            quantity=LOT_SIZE, price_type="MKT")

    elif leg_type == "PUT":
        for put in PREMIUM_PUTS:
            api.place_order(symbol=put["symbol"], buy_or_sell="BUY", product_type="NRML",
                            quantity=LOT_SIZE, price_type="MKT")
        for hedge in HEDGE_PUTS:
            api.place_order(symbol=hedge["symbol"], buy_or_sell="SELL", product_type="NRML",
                            quantity=LOT_SIZE, price_type="MKT")


# ========== Strategy Function ==========

def run_strategy(api, interval="5", lookback=50, ema_period=9):
    """Run straddle premium eating strategy"""

    # ---- Get premium prices (without hedge) ----
    call_premiums = [typical_price(fetch_data(api, call["symbol"], interval, lookback))
                     for call in PREMIUM_CALLS]
    put_premiums = [typical_price(fetch_data(api, put["symbol"], interval, lookback))
                    for put in PREMIUM_PUTS]

    total_call = sum(call_premiums)
    total_put = sum(put_premiums)

    # ---- Combined Premium ----
    combined = pd.DataFrame({"Call_TP": [total_call], "Put_TP": [total_put]})
    combined["Combined_Premium"] = combined["Call_TP"] + combined["Put_TP"]
    combined["EMA"] = combined["Combined_Premium"].ewm(span=ema_period).mean()

    # ---- Position tracker ----
    position = {"call": False, "put": False}

    # ---- Signal loop ----
    for i in range(1, len(combined)):
        price = combined["Combined_Premium"].iloc[i]
        ema = combined["EMA"].iloc[i]
        print(f"Price={price}, EMA={ema}, CallPos={position['call']}, PutPos={position['put']}")
    
        # ✅ Entry: if combined < EMA → sell missing legs
        if price < ema:
            if not position["call"]:
                position["call"] = True
                place_leg_entry(api, leg_type="CALL")

            if not position["put"]:
                position["put"] = True
                place_leg_entry(api, leg_type="PUT")

        # ✅ Exit: if combined > EMA → exit faster rising leg
        elif price > ema:
            call_change = combined["Call_TP"].iloc[i] - combined["Call_TP"].iloc[i-1]
            put_change = combined["Put_TP"].iloc[i] - combined["Put_TP"].iloc[i-1]

            if call_change > put_change and position["call"]:
                position["call"] = False
                place_leg_exit(api, leg_type="CALL")

            elif put_change > call_change and position["put"]:
                position["put"] = False
                place_leg_exit(api, leg_type="PUT")
