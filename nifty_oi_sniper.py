import asyncio
import websockets
import json
import pandas as pd
from datetime import datetime, timedelta
from rich.console import Console
from rich.table import Table
from rich.live import Live
from rich.panel import Panel
import os
import requests
from dotenv import load_dotenv

load_dotenv()

# --- Configuration ---
API_KEY = os.getenv("OPENALGO_API_KEY", "ae889b1edbefe02213577b4d4054847bc5edd3846ecbdacadb601235da1c8587")
WS_URL = os.getenv("OPENALGO_WS_URL", "ws://127.0.0.1:8765")
TG_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TG_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")

INDEX_SYMBOL = "NIFTY"
INDEX_EXCHANGE = "NSE_INDEX"
MONTHLY_EXPIRY = "27JAN26" 
STRIKE_STEP = 50
WINDOW_MINS = 30

console = Console()

class NiftyOISniper:
    def __init__(self):
        self.spot_price = 0.0
        self.fut_price = 0.0
        self.fut_oi = 0
        self.atm_strike = 0
        self.initial_atm = 0
        self.range_size = 10 
        self.symbols_data = {} 
        self.fut_symbol = ""
        self.history = [] 
        self.last_minute = None
        self.ce_mom = 0
        self.pe_mom = 0
        self.fut_mom = 0
        self.sentiment = "Neutral"
        self.last_alert_time = None

    def send_telegram(self, message):
        if not TG_TOKEN or not TG_CHAT_ID: return
        url = f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage"
        try:
            requests.post(url, data={"chat_id": TG_CHAT_ID, "text": message, "parse_mode": "Markdown"}, timeout=5)
        except Exception as e:
            console.print(f"[red]Telegram Error: {e}[/red]")

    def get_opt_symbol(self, strike, opt_type):
        return f"NIFTY{MONTHLY_EXPIRY}{strike}{opt_type}"

    async def get_futures_symbol(self):
        return f"NIFTY{MONTHLY_EXPIRY}FUT"

    async def start(self):
        self.fut_symbol = await self.get_futures_symbol()
        console.print(f"[yellow]🚀 Nifty OI Sniper Starting... (Window: {WINDOW_MINS}m)[/yellow]")
        
        async with websockets.connect(WS_URL) as websocket:
            await websocket.send(json.dumps({"action": "authenticate", "api_key": API_KEY}))
            
            with Live(self.generate_display(), refresh_per_second=1) as live:
                async for message in websocket:
                    data = json.loads(message)
                    
                    if data.get("type") == "auth" and data.get("status") == "success":
                        await websocket.send(json.dumps({
                            "action": "subscribe", "symbol": INDEX_SYMBOL, 
                            "exchange": INDEX_EXCHANGE, "mode": 1
                        }))
                        await websocket.send(json.dumps({
                            "action": "subscribe", "symbol": self.fut_symbol, 
                            "exchange": "NFO", "mode": 2
                        }))
                    
                    elif data.get("type") == "market_data":
                        self.handle_market_data(data, websocket)
                        self.update_momentum()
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

    def subscribe_range(self, websocket):
        loop = asyncio.get_event_loop()
        start = self.initial_atm - (self.range_size * STRIKE_STEP)
        end = self.initial_atm + (self.range_size * STRIKE_STEP)
        for strike in range(start, end + STRIKE_STEP, STRIKE_STEP):
            for t in ["CE", "PE"]:
                sym = self.get_opt_symbol(strike, t)
                self.symbols_data[sym] = {'current_oi': 0, 'strike': strike, 'type': t}
                loop.create_task(websocket.send(json.dumps({
                    "action": "subscribe", "symbol": sym, "exchange": "NFO", "mode": 2
                })))

    def update_momentum(self):
        now = datetime.now()
        curr_minute = now.replace(second=0, microsecond=0)
        ce_sum = sum(d['current_oi'] for d in self.symbols_data.values() if d['type'] == 'CE')
        pe_sum = sum(d['current_oi'] for d in self.symbols_data.values() if d['type'] == 'PE')
        
        if self.last_minute is None or curr_minute > self.last_minute:
            self.history.append({'time': curr_minute, 'ce_oi': ce_sum, 'pe_oi': pe_sum, 'fut_oi': self.fut_oi})
            self.last_minute = curr_minute
            if len(self.history) > WINDOW_MINS + 1: self.history.pop(0)

        if len(self.history) >= 2:
            start_snapshot = self.history[0]
            self.ce_mom = ce_sum - start_snapshot['ce_oi']
            self.pe_mom = pe_sum - start_snapshot['pe_oi']
            self.fut_mom = self.fut_oi - start_snapshot['fut_oi']
            
            old_sentiment = self.sentiment
            if self.fut_mom > 0:
                if self.pe_mom > (self.ce_mom * 2) and self.pe_mom > 50000:
                    self.sentiment = "🚀 [bold green]SEVERE BULLISH[/bold green]"
                elif self.ce_mom > (self.pe_mom * 2) and self.ce_mom > 50000:
                    self.sentiment = "📉 [bold red]SEVERE BEARISH[/bold red]"
                else:
                    self.sentiment = "Neutral Momentum"
            else:
                self.sentiment = "Wait for Fut OI Support"

            # Alert logic: Send telegram if sentiment changes to Severe and at least 5 mins passed since last alert
            if ("SEVERE" in self.sentiment) and (self.sentiment != old_sentiment):
                if not self.last_alert_time or (now - self.last_alert_time) > timedelta(minutes=5):
                    alert_msg = (f"🎯 *OI SNIPER ALERT*\n\n"
                                f"Signal: {self.sentiment.replace('[bold green]','').replace('[/bold green]','').replace('[bold red]','').replace('[/bold red]','')}\n"
                                f"Spot: {self.spot_price}\n"
                                f"Fut OI Chg: {self.fut_mom:+,.0f}\n"
                                f"PE Mom: {self.pe_mom:+,.0f}\n"
                                f"CE Mom: {self.ce_mom:+,.0f}")
                    self.send_telegram(alert_msg)
                    self.last_alert_time = now

    def generate_display(self):
        table = Table(title=f"🎯 NIFTY OI SNIPER (30m Window)")
        table.add_column("Indicator", style="cyan")
        table.add_column("Current Value", style="white")
        table.add_column("Rolling {WINDOW_MINS}m Chg", style="magenta")
        table.add_row("Nifty Spot", f"{self.spot_price:,.2f}", "-")
        table.add_row("Nifty Fut", f"{self.fut_price:,.2f}", f"{self.fut_mom:+,.0f}")
        table.add_row("Futures OI", f"{self.fut_oi:,.0f}", f"{self.fut_mom:+,.0f}")
        table.add_section()
        ce_cur = sum(d['current_oi'] for d in self.symbols_data.values() if d['type']=='CE')
        pe_cur = sum(d['current_oi'] for d in self.symbols_data.values() if d['type']=='PE')
        table.add_row("Total CE OI", f"{ce_cur:,.0f}", f"{self.ce_mom:+,.0f}")
        table.add_row("Total PE OI", f"{pe_cur:,.0f}", f"{self.pe_mom:+,.0f}")
        table.add_row("OI Divergence", "-", f"{self.pe_mom - self.ce_mom:+,.0f}")
        table.add_section()
        table.add_row("SENTIMENT", self.sentiment, "")
        table.add_row("Latest Alert", self.last_alert_time.strftime("%H:%M:%S") if self.last_alert_time else "None")
        return Panel(table, subtitle=f"Tracking ATM +/- 500 | Expiry: {MONTHLY_EXPIRY}")

if __name__ == "__main__":
    sniper = NiftyOISniper()
    try:
        asyncio.run(sniper.start())
    except KeyboardInterrupt: pass
    except Exception as e: console.print(f"[red]Error: {e}[/red]")
