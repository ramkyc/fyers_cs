import os
import requests

HOST = os.getenv("OPENALGO_HOST", "http://127.0.0.1:5000")
API_KEY = os.getenv("OPENALGO_API_KEY")
CENTRALIZE = os.getenv("CENTRALIZE_SANDBOX", "false").lower() in ("1", "true", "yes")
CENTRALIZE_STRICT = os.getenv("CENTRALIZE_SANDBOX_STRICT", "true").lower() in ("1", "true", "yes")


def _post(path, payload):
    url = HOST.rstrip('/') + path
    headers = {"Content-Type": "application/json"}
    try:
        r = requests.post(url, json=payload, headers=headers, timeout=5)
        try:
            return r.status_code, r.json()
        except Exception:
            return r.status_code, {}
    except Exception:
        # Network error
        raise


def post_order(symbol, exchange, action, quantity, price=None, order_type="MARKET", meta=None):
    if not CENTRALIZE:
        return False
    payload = {
        "api_key": API_KEY,
        "symbol": symbol,
        "exchange": exchange,
        "action": action,
        "quantity": quantity,
        "order_type": order_type
    }
    if price is not None:
        payload["price"] = price
    if meta is not None:
        payload["meta"] = meta

    status, data = _post("/api/v1/placeorder", payload)
    ok = (status == 200) and (isinstance(data, dict) and data.get("status") in ("success", True))
    if not ok and CENTRALIZE_STRICT:
        # In strict mode, raise so callers must handle/stop
        raise RuntimeError(f"central post_order failed: status={status} data={data}")
    return ok


def save_open_trade(trade):
    """Attempt to register/open trade on central EC2 openalgo by placing equivalent orders.
    trade: dict, may contain keys: 'symbol','exchange','qty','price','legs' (list of leg dicts)
    Returns True if remote accepted, False otherwise.
    """
    if not CENTRALIZE:
        return False

    # If legs present, send each leg as an order; otherwise send single order
    if "legs" in trade and isinstance(trade["legs"], list):
        ok_any = False
        for leg in trade["legs"]:
            sym = leg.get("symbol")
            exch = leg.get("exchange", "NFO")
            action = leg.get("action", "BUY")
            qty = leg.get("qty", 0)
            price = leg.get("price")
            ok = post_order(sym, exch, action, qty, price=price, order_type=leg.get("order_type", "MARKET"), meta=trade)
            ok_any = ok_any or ok
        return ok_any
    else:
        sym = trade.get("symbol") or trade.get("sym")
        exch = trade.get("exchange", "NFO")
        action = trade.get("action", "BUY")
        qty = trade.get("qty") or trade.get("quantity") or 0
        price = trade.get("price") or trade.get("entry_price")
        return post_order(sym, exch, action, qty, price=price, order_type=trade.get("order_type", "MARKET"), meta=trade)


def save_close_trade(trade):
    """Attempt to close/exit trade on central server. We'll call placeorder with action 'CLOSE' or 'EXIT'.
    Accepts dict or simple ids.
    """
    if not CENTRALIZE:
        return False

    # If trade has legs, attempt to close each leg by sending CLOSE for the symbol
    if isinstance(trade, dict) and "legs" in trade and isinstance(trade["legs"], list):
        ok_any = False
        for leg in trade["legs"]:
            sym = leg.get("symbol")
            exch = leg.get("exchange", "NFO")
            qty = leg.get("qty", 0)
            ok = post_order(sym, exch, "CLOSE", qty, order_type="MARKET", meta={"close": True})
            ok_any = ok_any or ok
        return ok_any
    elif isinstance(trade, dict):
        sym = trade.get("symbol") or trade.get("sym")
        exch = trade.get("exchange", "NFO")
        qty = trade.get("qty") or trade.get("quantity") or 0
        return post_order(sym, exch, "CLOSE", qty, order_type=trade.get("order_type", "MARKET"), meta={"close": True})
    else:
        # Unknown format; bail
        if CENTRALIZE_STRICT:
            raise RuntimeError("Unsupported trade format for central close")
        return False
