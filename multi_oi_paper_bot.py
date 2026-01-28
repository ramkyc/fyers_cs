import asyncio
import websockets
import json
import pandas as pd
from datetime import datetime, timedelta, time
from rich.console import Console
from rich.table import Table
from rich.live import Live
from rich.panel import Panel
import os
import sqlite3
import requests
from dotenv import load_dotenv

load_dotenv()

# --- Configuration ---
API_KEY = os.getenv("OPENALGO_API_KEY")
WS_URL = os.getenv("OPENALGO_WS_URL", "ws://127.0.0.1:8765")
TG_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TG_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")

WINDOW_MINS = 30
DB_FILE = "multi_oi_paper_trades.db"

# Multi-Index Config
BOT_CONFIG = {
    'NIFTY': {
        'exchange': 'NSE_INDEX',
        'nfo_prefix': 'NIFTY',
        'opt_expiry': '27JAN26',
        'fut_expiry': '26JAN', # Monthly Future
        'step': 50,
        'freeze': 1800,
        'min_mom': 500000, 
        'ratio': 3.0
    },
    'BANKNIFTY': {
        'exchange': 'NSE_INDEX',
        'nfo_prefix': 'BANKNIFTY',
        'opt_expiry': '27JAN26',
        'fut_expiry': '26JAN',
        'step': 100,
        'freeze': 900,
        'min_mom': 250000,
        'ratio': 3.0
    },
    'SENSEX': {
        'exchange': 'BSE_INDEX',
        'nfo_prefix': 'SENSEX',
        'opt_expiry': '29JAN26',
        'fut_expiry': '26JAN',
        'step': 100,
        'freeze': 1000,
        'min_mom': 25000, # Increased for better selectivity after backtest review
        'ratio': 4.0      # Stricter for Sensex to avoid noise
    }
}

console = Console()

class MultiOIPaperBot:
    def __init__(self):
        self._init_db()
        self.data = {sym: {
            'spot': 0.0, 'fut_p': 0.0, 'fut_oi': 0, 'initial_atm': 0,
            'ce_mom': 0, 'pe_mom': 0, 'fut_mom': 0, 'sentiment': 'Neutral',
            'history': [], 'active_trade': None, 'symbols': {} # Option symbols
        } for sym in BOT_CONFIG}
        self.last_minute = None

    def _init_db(self):
        conn = sqlite3.connect(DB_FILE)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                idx TEXT, entry_time TEXT, exit_time TEXT, type TEXT, 
                sym TEXT, strike INTEGER, qty INTEGER, entry_price REAL, exit_price REAL, 
                pnl REAL, reason TEXT, status TEXT
            )
        """)
        conn.close()

    def send_telegram(self, message):
        if not TG_TOKEN or not TG_CHAT_ID: return
        url = f"https://api.telegram.org/bot{TG_TOKEN} /sendMessage"
        try:
            requests.post(url, data={"chat_id": TG_CHAT_ID, "text": f"🤖 *MULTI-OI BOT*\n{message}", "parse_mode": "Markdown"}, timeout=5)
        except: pass

    async def start(self):
        console.print("[bold green]🚀 Multi-Index Paper Bot Starting...[/bold green]")
        async with websockets.connect(WS_URL) as websocket:
            await websocket.send(json.dumps({"action": "authenticate", "api_key": API_KEY}))
            with Live(self.generate_display(), refresh_per_second=1) as live:
                async for message in websocket:
                    msg = json.loads(message)
                    if msg.get("type") == "auth" and msg.get("status") == "success":
                        await self.subscribe_all(websocket)
                    elif msg.get("type") == "market_data":
                        self.handle_market_data(msg, websocket)
                        self.process_logic()
                        live.update(self.generate_display())

    async def subscribe_all(self, ws):
        for idx, cfg in BOT_CONFIG.items():
            # Subscribe Spot
            await ws.send(json.dumps({"action": "subscribe", "symbol": idx, "exchange": cfg['exchange'], "mode": 1}))
            # Subscribe Fut
            fut_sym = f"{cfg['nfo_prefix']}{cfg['fut_expiry']}FUT"
            await ws.send(json.dumps({"action": "subscribe", "symbol": fut_sym, "exchange": "NFO" if "NIFTY" in idx else "BFO", "mode": 2}))

    def handle_market_data(self, packet, ws):
        sym = packet.get("symbol")
        data = packet.get("data", {})
        
        # Determine which index this symbol belongs to
        target_idx = None
        if sym in BOT_CONFIG: target_idx = sym
        elif "FUT" in sym: 
            for k,v in BOT_CONFIG.items(): 
                if v['nfo_prefix'] in sym: target_idx = k
        else:
            for k,v in BOT_CONFIG.items():
                if sym in self.data[k]['symbols']: target_idx = k
        
        if not target_idx: return

        idx_data = self.data[target_idx]
        cfg = BOT_CONFIG[target_idx]

        if sym == target_idx:
            idx_data['spot'] = data.get("ltp", idx_data['spot'])
            if idx_data['initial_atm'] == 0 and idx_data['spot'] > 0:
                idx_data['initial_atm'] = round(idx_data['spot'] / cfg['step']) * cfg['step']
                self.subscribe_options(target_idx, ws)
        elif "FUT" in sym:
            idx_data['fut_p'] = data.get("ltp", idx_data['fut_p'])
            idx_data['fut_oi'] = data.get("oi", idx_data['fut_oi'])
        elif sym in idx_data['symbols']:
            idx_data['symbols'][sym]['oi'] = data.get("oi", idx_data['symbols'][sym]['oi'])
            idx_data['symbols'][sym]['ltp'] = data.get("ltp", idx_data['symbols'][sym]['ltp'])

    def subscribe_options(self, idx, ws):
        cfg = BOT_CONFIG[idx]
        loop = asyncio.get_event_loop()
        base = self.data[idx]['initial_atm']
        exch = "NFO" if "NIFTY" in idx else "BFO"
        for i in range(-10, 11):
            stk = base + (i * cfg['step'])
            for t in ["CE", "PE"]:
                opt_sym = f"{cfg['nfo_prefix']}{cfg['opt_expiry']}{stk}{t}"
                self.data[idx]['symbols'][opt_sym] = {'oi': 0, 'ltp': 0, 'type': t, 'strike': stk}
                loop.create_task(ws.send(json.dumps({"action": "subscribe", "symbol": opt_sym, "exchange": exch, "mode": 2})))

    def process_logic(self):
        now = datetime.now()
        curr_min = now.replace(second=0, microsecond=0)
        
        if self.last_minute is None or curr_min > self.last_minute:
            for idx in BOT_CONFIG:
                d = self.data[idx]
                ce_s = sum(v['oi'] for v in d['symbols'].values() if v['type'] == 'CE')
                pe_s = sum(v['oi'] for v in d['symbols'].values() if v['type'] == 'PE')
                d['history'].append({'t': curr_min, 'ce': ce_s, 'pe': pe_s, 'fo': d['fut_oi']})
                if len(d['history']) > WINDOW_MINS + 1: d['history'].pop(0)
            self.last_minute = curr_min

        for idx in BOT_CONFIG:
            d = self.data[idx]
            cfg = BOT_CONFIG[idx]
            if len(d['history']) >= 2:
                start = d['history'][0]
                ce_now = sum(v['oi'] for v in d['symbols'].values() if v['type'] == 'CE')
                pe_now = sum(v['oi'] for v in d['symbols'].values() if v['type'] == 'PE')
                d['ce_mom'] = ce_now - start['ce']
                d['pe_mom'] = pe_now - start['pe']
                d['fut_mom'] = d['fut_oi'] - start['fo']
                
                # Signal Logic
                if d['fut_mom'] > 0:
                    if d['pe_mom'] > (d['ce_mom'] * cfg['ratio']) and d['pe_mom'] > cfg['min_mom']:
                        d['sentiment'] = "🚀 [green]BULLISH[/green]"
                        self.entry(idx, "CE")
                    elif d['ce_mom'] > (d['pe_mom'] * cfg['ratio']) and d['ce_mom'] > cfg['min_mom']:
                        d['sentiment'] = "📉 [red]BEARISH[/red]"
                        self.entry(idx, "PE")
                    else: d['sentiment'] = "Neutral"
                else: d['sentiment'] = "Wait for Support"
            
            if d['active_trade']: self.exit_check(idx)

    def entry(self, idx, ot):
        d = self.data[idx]
        if d['active_trade']: return
        stk = round(d['spot'] / BOT_CONFIG[idx]['step']) * BOT_CONFIG[idx]['step']
        sym = f"{BOT_CONFIG[idx]['nfo_prefix']}{BOT_CONFIG[idx]['opt_expiry']}{stk}{ot}"
        p = d['symbols'].get(sym, {}).get('ltp', 0)
        if p > 0:
            d['active_trade'] = {'idx': idx, 'type': f'BUY_{ot}', 'ot': ot, 'stk': stk, 'ep': p, 'qty': BOT_CONFIG[idx]['freeze'], 'sym': sym, 'et': datetime.now()}
            self.db_save(d['active_trade'])
            self.send_telegram(f"✅ *{idx} ENTRY*: {ot} @ {p}")

    def exit_check(self, idx):
        d = self.data[idx]
        t = d['active_trade']
        trig = False; r = ""
        if (t['ot'] == 'CE' and d['ce_mom'] > (d['pe_mom'] * 0.8)) or (t['ot'] == 'PE' and d['pe_mom'] > (d['ce_mom'] * 0.8)):
            trig = True; r = "Reversal"
        if datetime.now().time() > time(15, 15): trig = True; r = "EOD"
        
        if trig:
            lp = d['symbols'].get(t['sym'], {}).get('ltp', 0)
            if lp > 0:
                pnl = (lp - t['ep']) * t['qty']
                self.db_close(idx, lp, r, pnl)
                self.send_telegram(f"🛑 *{idx} EXIT*: @ {lp} ({r})\nPnL: ₹{pnl:,.2f}")
                d['active_trade'] = None

    def db_save(self, t):
        from central_sandbox import save_open_trade, CENTRALIZE_STRICT
        trade = {
            'bot': 'multi_oi', 'idx': t['idx'], 'symbol': t.get('sym'), 'sym': t.get('sym'),
            'strike': t.get('stk'), 'qty': t.get('qty'), 'entry_price': t.get('ep'), 'time': t.get('et').isoformat()
        }
        try:
            ok = save_open_trade(trade)
            if ok:
                return
            # If not ok and not strict, raise to be handled uniformly
            if CENTRALIZE_STRICT:
                raise RuntimeError("central save returned False")
        except Exception as e:
            # Alert and stop to enforce centralized storage
            try: self.send_telegram(f"❌ Central sandbox save failed for entry: {e}")
            except: pass
            raise

    def db_close(self, idx, lp, r, pnl):
        from central_sandbox import save_close_trade, CENTRALIZE_STRICT
        try:
            trade = {'bot': 'multi_oi', 'idx': idx, 'symbol': None, 'qty': None}
            ok = save_close_trade(trade)
            if ok:
                return
            if CENTRALIZE_STRICT:
                raise RuntimeError("central close returned False")
        except Exception as e:
            try: self.send_telegram(f"❌ Central sandbox save failed for close: {e}")
            except: pass
            raise

    def generate_display(self):
        main_table = Table(title="🤖 MULTI-INDEX OI PAPER BOT", box=None)
        for idx in BOT_CONFIG:
            d = self.data[idx]
            sub = Table(show_header=False)
            sub.add_row(f"[bold cyan]{idx}[/bold cyan]", f"Spot: {d['spot']:,.2f}")
            sub.add_row("Sentiment", d['sentiment'])
            sub.add_row("Pos", f"{d['active_trade']['type']} @ {d['active_trade']['ep']}" if d['active_trade'] else "NONE")
            sub.add_row("CE/PE Mom", f"{d['ce_mom']/1000:.1f}k / {d['pe_mom']/1000:.1f}k")
            main_table.add_row(Panel(sub))
        return main_table

if __name__ == "__main__":
    bot = MultiOIPaperBot(); asyncio.run(bot.start())
