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

INDEX_SYMBOL = "NIFTY"
INDEX_EXCHANGE = "NSE_INDEX"
MONTHLY_EXPIRY = "27JAN26" 
STRIKE_STEP = 50
WINDOW_MINS = 30
FREEZE_QTY = 1800

# Selective Criteria
MOM_RATIO = 3.0
MIN_OI_MOM = 300000

console = Console()
DB_FILE = "oi_paper_trades.db"

class NiftyOIPaperBot:
    def __init__(self):
        self._init_db()
        self.spot_price = 0.0
        self.fut_price = 0.0
        self.fut_oi = 0
        self.atm_strike = 0
        self.initial_atm = 0
        self.range_size = 10 
        self.symbols_data = {} 
        self.fut_symbol = f"NIFTY{MONTHLY_EXPIRY}FUT"
        self.history = [] 
        self.last_minute = None
        self.ce_mom = 0
        self.pe_mom = 0
        self.fut_mom = 0
        self.sentiment = "Neutral"
        self.active_trade = None

    def _init_db(self):
        conn = sqlite3.connect(DB_FILE)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                entry_time TEXT,
                exit_time TEXT,
                type TEXT,
                strike INTEGER,
                qty INTEGER,
                entry_price REAL,
                exit_price REAL,
                gross_pnl REAL,
                status TEXT
            )
        """)
        conn.close()

    def send_telegram(self, message):
        if not TG_TOKEN or not TG_CHAT_ID: return
        url = f"https://api.telegram.org/bot{TG_TOKEN} /sendMessage"
        try:
            requests.post(url, data={"chat_id": TG_CHAT_ID, "text": f"🤖 *OI PAPER BOT*\n{message}", "parse_mode": "Markdown"}, timeout=5)
        except: pass

    async def start(self):
        console.print(f"[bold cyan]🚀 Bot Initialized. Monitoring Nifty...[/bold cyan]")
        async with websockets.connect(WS_URL) as websocket:
            await websocket.send(json.dumps({"action": "authenticate", "api_key": API_KEY}))
            with Live(self.generate_display(), refresh_per_second=1) as live:
                async for message in websocket:
                    data = json.loads(message)
                    if data.get("type") == "auth" and data.get("status") == "success":
                        await websocket.send(json.dumps({"action": "subscribe", "symbol": INDEX_SYMBOL, "exchange": INDEX_EXCHANGE, "mode": 1}))
                        await websocket.send(json.dumps({"action": "subscribe", "symbol": self.fut_symbol, "exchange": "NFO", "mode": 2}))
                    elif data.get("type") == "market_data":
                        self.handle_market_data(data, websocket)
                        self.process_logic()
                        live.update(self.generate_display())

    def handle_market_data(self, packet, websocket):
        symbol = packet.get("symbol")
        data = packet.get("data", {})
        if symbol == INDEX_SYMBOL:
            self.spot_price = data.get("ltp", self.spot_price)
            if self.initial_atm == 0 and self.spot_price > 0:
                self.atm_strike = round(self.spot_price / STRIKE_STEP) * STRIKE_STEP
                self.initial_atm = self.atm_strike
                self.subscribe_range(websocket)
        elif symbol == self.fut_symbol:
            self.fut_price = data.get("ltp", self.fut_price)
            self.fut_oi = data.get("oi", self.fut_oi)
        elif symbol in self.symbols_data:
            self.symbols_data[symbol]['current_oi'] = data.get("oi", self.symbols_data[symbol]['current_oi'])
            self.symbols_data[symbol]['ltp'] = data.get("ltp", self.symbols_data[symbol].get('ltp', 0))

    def subscribe_range(self, websocket):
        loop = asyncio.get_event_loop()
        start = self.initial_atm - (self.range_size * STRIKE_STEP)
        end = self.initial_atm + (self.range_size * STRIKE_STEP)
        for strike in range(start, end + STRIKE_STEP, STRIKE_STEP):
            for t in ["CE", "PE"]:
                sym = f"NIFTY{MONTHLY_EXPIRY}{strike}{t}"
                self.symbols_data[sym] = {'current_oi': 0, 'strike': strike, 'type': t, 'ltp': 0}
                loop.create_task(websocket.send(json.dumps({"action": "subscribe", "symbol": sym, "exchange": "NFO", "mode": 2})))

    def process_logic(self):
        now = datetime.now()
        curr_min = now.replace(second=0, microsecond=0)
        ce_sum = sum(d['current_oi'] for d in self.symbols_data.values() if d['type'] == 'CE')
        pe_sum = sum(d['current_oi'] for d in self.symbols_data.values() if d['type'] == 'PE')

        if self.last_minute is None or curr_min > self.last_minute:
            self.history.append({'time': curr_min, 'ce_oi': ce_sum, 'pe_oi': pe_sum, 'fut_oi': self.fut_oi})
            self.last_minute = curr_min
            if len(self.history) > WINDOW_MINS + 1: self.history.pop(0)

        if len(self.history) >= 2:
            start_snap = self.history[0]
            self.ce_mom = ce_sum - start_snap['ce_oi']
            self.pe_mom = pe_sum - start_snap['pe_oi']
            self.fut_mom = self.fut_oi - start_snap['fut_oi']
            
            # Sentiment Logic
            if self.fut_mom > 0:
                if self.pe_mom > (self.ce_mom * MOM_RATIO) and self.pe_mom > MIN_OI_MOM:
                    self.sentiment = "🚀 [bold green]SELECTIVE BULLISH[/bold green]"
                    self.attempt_entry("CE")
                elif self.ce_mom > (self.pe_mom * MOM_RATIO) and self.ce_mom > MIN_OI_MOM:
                    self.sentiment = "📉 [bold red]SELECTIVE BEARISH[/bold red]"
                    self.attempt_entry("PE")
                else: self.sentiment = "Neutral Momentum"
            else: self.sentiment = "Wait for Fut Support"

        # Auto Exit Check
        if self.active_trade:
            self.check_exit_logic()

    def attempt_entry(self, opt_type):
        if self.active_trade: return
        strike = round(self.spot_price / STRIKE_STEP) * STRIKE_STEP
        sym = f"NIFTY{MONTHLY_EXPIRY}{strike}{opt_type}"
        price = self.symbols_data.get(sym, {}).get('ltp', 0)
        
        if price > 0:
            self.active_trade = {'entry_time': datetime.now(), 'type': f'BUY_{opt_type}', 'opt_type': opt_type, 'strike': strike, 'entry_price': price, 'qty': FREEZE_QTY, 'sym': sym}
            self.save_trade_to_db(self.active_trade)
            self.send_telegram(f"✅ *ENTRY*: Buy {sym} @ {price}\nQty: {FREEZE_QTY}")

    def check_exit_logic(self):
        # Exit on Reversal or EOD
        now = datetime.now()
        exit_triggered = False
        reason = ""
        
        # 1. Reversal Check (Using Buffer as per backtest)
        if self.active_trade['opt_type'] == 'CE' and self.ce_mom > (self.pe_mom * 0.8):
            exit_triggered = True; reason = "OI Reversal"
        elif self.active_trade['opt_type'] == 'PE' and self.pe_mom > (self.ce_mom * 0.8):
            exit_triggered = True; reason = "OI Reversal"
        
        # 2. EOD Check
        if now.time() > time(15, 15):
            exit_triggered = True; reason = "EOD Squareoff"

        if exit_triggered:
            price = self.symbols_data.get(self.active_trade['sym'], {}).get('ltp', 0)
            if price > 0:
                self.close_trade_db(price, reason)
                pnl = (price - self.active_trade['entry_price']) * FREEZE_QTY
                self.send_telegram(f"🛑 *EXIT*: Close {self.active_trade['sym']} @ {price}\nReason: {reason}\nPnL: ₹{pnl:,.2f}")
                self.active_trade = None

    def save_trade_to_db(self, trade):
        from central_sandbox import save_open_trade, CENTRALIZE_STRICT
        t = {
            'bot': 'nifty_oi', 'symbol': trade.get('sym') or trade.get('opt_symbol') or None,
            'strike': trade.get('strike'), 'qty': trade.get('qty'), 'entry_price': trade.get('entry_price'), 'time': trade.get('entry_time').isoformat()
        }
        try:
            ok = save_open_trade(t)
            if ok:
                return
            if CENTRALIZE_STRICT:
                raise RuntimeError("central save returned False")
        except Exception as e:
            try: self.send_telegram(f"❌ Central sandbox save failed for entry: {e}")
            except: pass
            raise

    def close_trade_db(self, exit_price, reason):
        from central_sandbox import save_close_trade, CENTRALIZE_STRICT
        try:
            trade = {'bot': 'nifty_oi', 'symbol': self.active_trade.get('sym'), 'qty': self.active_trade.get('qty')}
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
        table = Table(title=f"🤖 NIFTY OI PAPER BOT (Freeze: {FREEZE_QTY})")
        table.add_column("Indicator")
        table.add_column("Value")
        table.add_row("Spot", f"{self.spot_price:,.2f}")
        table.add_row("Positions", "1 ACTIVE" if self.active_trade else "NONE")
        table.add_section()
        table.add_row("CE Momentum (30m)", f"{self.ce_mom:+,.0f}")
        table.add_row("PE Momentum (30m)", f"{self.pe_mom:+,.0f}")
        table.add_row("Fut Momentum (30m)", f"{self.fut_mom:+,.0f}")
        table.add_section()
        table.add_row("Status", self.sentiment)
        return Panel(table)

if __name__ == "__main__":
    bot = NiftyOIPaperBot(); asyncio.run(bot.start())
