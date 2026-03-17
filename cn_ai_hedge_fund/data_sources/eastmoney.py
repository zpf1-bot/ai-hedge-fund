"""EastMoney data source"""

import asyncio
import re
from datetime import datetime, timedelta
from typing import Dict, List, Optional

import httpx

from cn_ai_hedge_fund.core.cache import cache_client
from cn_ai_hedge_fund.core.constants import LIMIT_DOWN_PCT, LIMIT_UP_PCT
from cn_ai_hedge_fund.core.exceptions import DataSourceError
from cn_ai_hedge_fund.core.models import (
    DailyBar,
    ETFData,
    FinancialReport,
    IPOData,
    LongHubData,
    MarginData,
    MinuteBar,
    NorthMoneyFlow,
    OrderBook,
    StockQuote,
)
from cn_ai_hedge_fund.data_sources.base import DataSource
from cn_ai_hedge_fund.logger import logger


class EastMoneySource(DataSource):
    """EastMoney data source"""
    
    BASE_URL = "https://push2.eastmoney.com"
    
    def __init__(self):
        self.client = httpx.AsyncClient(timeout=30.0)
        self._session_id = None
    
    async def close(self):
        """Close client"""
        await self.client.aclose()
    
    def _convert_symbol(self, symbol: str) -> str:
        """Convert A-share symbol to EastMoney format"""
        if symbol.startswith("6"):
            return f"1.{symbol}"
        elif symbol.startswith("0") or symbol.startswith("3"):
            return f"0.{symbol}"
        elif symbol.startswith("8") or symbol.startswith("4"):
            return f"0.{symbol}"
        elif symbol.startswith("688"):
            return f"1.{symbol}"
        return symbol
    
    def _get_stock_type(self, symbol: str) -> str:
        """Get stock type for limit calculation"""
        if symbol.startswith("688"):
            return "kc"
        elif symbol.startswith("30"):
            return "chinesext"
        elif symbol.startswith(("0", "3")) and len(symbol) == 6:
            return "default"
        return "default"
    
    async def get_quote(self, symbol: str) -> Optional[StockQuote]:
        """Get real-time quote"""
        em_symbol = self._convert_symbol(symbol)
        
        try:
            url = f"{self.BASE_URL}/api/qt/stock/get"
            params = {
                "ut": "fa5fd1943c7b386f172d6893dbfba10b",
                "invt": "2",
                "fltt": "2",
                "fields": "f43,f44,f45,f46,f47,f48,f49,f50,f51,f52,f57,f58,f59,f60,f116,f117,f162,f167,f168,f169,f170,f171,f173,f177",
                "secids": em_symbol,
                "_": int(datetime.now().timestamp() * 1000),
            }
            
            response = await self.client.get(url, params=params)
            data = response.json()
            
            if data.get("data") and data["data"].get(em_symbol):
                stock_data = data["data"][em_symbol]
                return self._parse_quote(stock_data, symbol)
            
        except Exception as e:
            logger.error(f"Failed to get quote for {symbol}: {e}")
        
        return None
    
    def _parse_quote(self, data: dict, symbol: str) -> StockQuote:
        """Parse quote data"""
        price = data.get("f43", 0) / 1000
        prev_close = data.get("f46", 0) / 1000
        open_price = data.get("f44", 0) / 1000
        high = data.get("f45", 0) / 1000
        low = data.get("f50", 0) / 1000
        volume = data.get("f47", 0)
        amount = data.get("f48", 0)
        
        change_pct = 0
        if prev_close and prev_close > 0:
            change_pct = (price - prev_close) / prev_close
        
        stock_type = self._get_stock_type(symbol)
        limit_up_pct = LIMIT_UP_PCT.get(stock_type, LIMIT_UP_PCT["default"])
        limit_down_pct = LIMIT_DOWN_PCT.get(stock_type, LIMIT_DOWN_PCT["default"])
        
        name = data.get("f58", "")
        is_st = "ST" in name or "*ST" in name or "ST" in name
        
        limit_up = change_pct >= limit_up_pct - 0.001
        limit_down = change_pct <= limit_down_pct + 0.001
        
        exchange = "sh" if symbol.startswith("6") or symbol.startswith("688") else "sz"
        
        return StockQuote(
            symbol=symbol,
            name=name,
            price=price,
            change_pct=change_pct,
            volume=volume,
            amount=amount,
            open=open_price,
            high=high,
            low=low,
            prev_close=prev_close,
            limit_up=limit_up,
            limit_down=limit_down,
            is_st=is_st,
            exchange=exchange,
        )
    
    async def get_quotes(self, symbols: List[str]) -> Dict[str, StockQuote]:
        """Get multiple quotes"""
        results = {}
        
        tasks = [self.get_quote(symbol) for symbol in symbols]
        quotes = await asyncio.gather(*tasks, return_exceptions=True)
        
        for symbol, quote in zip(symbols, quotes):
            if isinstance(quote, StockQuote):
                results[symbol] = quote
            else:
                logger.warning(f"Failed to get quote for {symbol}: {quote}")
        
        return results
    
    async def get_minute_bars(
        self,
        symbol: str,
        interval: str = "1min",
        days: int = 5,
    ) -> List[MinuteBar]:
        """Get minute bars"""
        cache_key = f"minute_{symbol}_{interval}_{days}"
        cached = await cache_client.get_minute_bars(symbol, interval)
        if cached:
            return [MinuteBar(**bar) for bar in cached]
        
        try:
            em_symbol = self._convert_symbol(symbol)
            url = f"{self.BASE_URL}/api/qt/stock/kline/get"
            
            intervals_map = {
                "1min": "1",
                "5min": "5",
                "15min": "15",
                "30min": "30",
                "60min": "60",
            }
            
            params = {
                "ut": "fa5fd1943c7b386f172d6893dbfba10b",
                "fields1": "f1,f2,f3,f4,f5,f6",
                "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61,f62,f63,f64,f65",
                "klt": intervals_map.get(interval, "1"),
                "fqt": "0",
                "secids": em_symbol,
                "beg": f"{days}",
                "end": "20400101",
            }
            
            response = await self.client.get(url, params=params)
            data = response.json()
            
            bars = []
            if data.get("data") and data["data"].get("klines"):
                klines = data["data"]["klines"]
                for kline in klines:
                    parts = kline.split(",")
                    if len(parts) >= 6:
                        bars.append(MinuteBar(
                            symbol=symbol,
                            timestamp=datetime.strptime(parts[0], "%Y-%m-%d %H:%M:%S"),
                            open=float(parts[1]),
                            high=float(parts[2]),
                            low=float(parts[3]),
                            close=float(parts[4]),
                            volume=int(parts[5]),
                            amount=float(parts[6]) if len(parts) > 6 else 0,
                            interval=interval,
                        ))
            
            return bars
        
        except Exception as e:
            logger.error(f"Failed to get minute bars for {symbol}: {e}")
            return []
    
    async def get_daily_bars(
        self,
        symbol: str,
        start_date: str = None,
        end_date: str = None,
        limit: int = 100,
    ) -> List[DailyBar]:
        """Get daily bars"""
        days = limit
        if start_date and end_date:
            start = datetime.strptime(start_date, "%Y%m%d")
            end = datetime.strptime(end_date, "%Y%m%d")
            days = (end - start).days
        
        minute_bars = await self.get_minute_bars(symbol, "1min", days)
        
        daily_data = {}
        for bar in minute_bars:
            date = bar.timestamp.strftime("%Y%m%d")
            if date not in daily_data:
                daily_data[date] = {
                    "date": date,
                    "open": bar.open,
                    "high": bar.high,
                    "low": bar.low,
                    "close": bar.close,
                    "volume": 0,
                    "amount": 0,
                }
            else:
                daily_data[date]["high"] = max(daily_data[date]["high"], bar.high)
                daily_data[date]["low"] = min(daily_data[date]["low"], bar.low)
                daily_data[date]["close"] = bar.close
                daily_data[date]["volume"] += bar.volume
                daily_data[date]["amount"] += bar.amount
        
        return [DailyBar(symbol=symbol, **v) for v in daily_data.values()]
    
    async def get_order_book(self, symbol: str) -> Optional[OrderBook]:
        """Get order book (10 levels)"""
        try:
            em_symbol = self._convert_symbol(symbol)
            url = f"{self.BASE_URL}/api/qt/stock/book"
            params = {
                "ut": "fa5fd1943c7b386f172d6893dbfba10b",
                "secids": em_symbol,
                "pb": "1",
                "_": int(datetime.now().timestamp() * 1000),
            }
            
            response = await self.client.get(url, params=params)
            data = response.json()
            
            if data.get("data") and data["data"].get(em_symbol):
                book_data = data["data"][em_symbol]
                
                bids = []
                asks = []
                
                if "data" in book_data:
                    for i, bid in enumerate(book_data["data"].get("bid", [])[:10]):
                        bids.append({
                            "price": bid[0] / 1000,
                            "volume": bid[1],
                            "orders": bid[2] if len(bid) > 2 else 0,
                        })
                    
                    for i, ask in enumerate(book_data["data"].get("ask", [])[:10]):
                        asks.append({
                            "price": ask[0] / 1000,
                            "volume": ask[1],
                            "orders": ask[2] if len(ask) > 2 else 0,
                        })
                
                return OrderBook(
                    symbol=symbol,
                    bids=bids,
                    asks=asks,
                )
        
        except Exception as e:
            logger.error(f"Failed to get order book for {symbol}: {e}")
        
        return None
    
    async def get_financial_report(
        self,
        symbol: str,
        report_type: str = "annual",
    ) -> Optional[FinancialReport]:
        """Get financial report"""
        try:
            url = f"{self.BASE_URL}/api/qt/stock/financial/get"
            params = {
                "ut": "fa5fd1943c7b386f172d6893dbfba10b",
                "secids": self._convert_symbol(symbol),
                "fields": "f57,f58,f84,f85,f116,f117,f127,f128,f187,f188,f189,f190,f191,f192,f193,f194,f195,f196,f197,f198,f199,f200,f201,f202,f203,f204,f205,f206",
            }
            
            response = await self.client.get(url, params=params)
            data = response.json()
            
            if data.get("data"):
                fdata = data["data"]
                return FinancialReport(
                    symbol=symbol,
                    report_date=fdata.get("report_date", ""),
                    revenue=fdata.get("f84", 0) / 1e8,
                    net_profit=fdata.get("f85", 0) / 1e8,
                    eps=fdata.get("f116", 0) / 100,
                    roe=fdata.get("f127", 0) / 100,
                    debt_ratio=fdata.get("f197", 0) / 100,
                    gross_margin=fdata.get("f187", 0) / 100,
                    net_margin=fdata.get("f188", 0) / 100,
                    pe=fdata.get("f116", 0) / 100 if fdata.get("f116") else 0,
                    pb=fdata.get("f117", 0) / 100 if fdata.get("f117") else 0,
                )
        
        except Exception as e:
            logger.error(f"Failed to get financial report for {symbol}: {e}")
        
        return None
    
    async def get_north_money_flow(self, symbol: str = None) -> List[NorthMoneyFlow]:
        """Get northbound money flow"""
        try:
            if symbol:
                url = f"{self.BASE_URL}/api/qt/stock/fflow/daykline/get"
                params = {
                    "ut": "fa5fd1943c7b386f172d6893dbfba10b",
                    "secid": self._convert_symbol(symbol),
                    "fields1": "f1,f2,f3,f7",
                    "fields2": "f51,f52",
                    "lmt": "10",
                }
            else:
                url = f"{self.BASE_URL}/api/qt/stock/fflow/bk/get"
                params = {
                    "ut": "fa5fd1943c7b386f172d6893dbfba10b",
                    "fields1": "f1,f2,f3,f7",
                    "fields2": "f51,f52",
                    "lmt": "50",
                }
            
            response = await self.client.get(url, params=params)
            data = response.json()
            
            results = []
            if data.get("data"):
                for item in data["data"].get("daykline", []):
                    results.append(NorthMoneyFlow(
                        symbol=symbol or "",
                        name="",
                        net_inflow=item.get("f7", 0) / 10000,
                        direction="buy" if item.get("f7", 0) > 0 else "sell",
                        continuous_days=0,
                    ))
            
            return results
        
        except Exception as e:
            logger.error(f"Failed to get north money flow: {e}")
            return []
    
    async def get_main_money_flow(self, symbol: str) -> Dict:
        """Get main money flow"""
        try:
            url = f"{self.BASE_URL}/api/qt/stock/fflow/daykline/get"
            params = {
                "ut": "fa5fd1943c7b386f172d6893dbfba10b",
                "secid": self._convert_symbol(symbol),
                "fields1": "f1,f2,f3,f7,f8,f9,f10,f11",
                "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61,f62,f63,f64,f65",
                "lmt": "5",
            }
            
            response = await self.client.get(url, params=params)
            data = response.json()
            
            if data.get("data"):
                return data["data"]
        
        except Exception as e:
            logger.error(f"Failed to get main money flow for {symbol}: {e}")
        
        return {}
    
    async def get_margin_data(self, symbol: str) -> Optional[MarginData]:
        """Get margin trading data"""
        try:
            url = f"{self.BASE_URL}/api/qt/stock/margin/get"
            params = {
                "ut": "fa5fd1943c7b386f172d6893dbfba10b",
                "secid": self._convert_symbol(symbol),
                "fields": "f2,f3,f4,f7,f8,f9,f10,f12",
            }
            
            response = await self.client.get(url, params=params)
            data = response.json()
            
            if data.get("data"):
                mdata = data["data"]
                return MarginData(
                    symbol=symbol,
                    margin_balance=mdata.get("f2", 0) / 10000,
                    short_balance=mdata.get("f7", 0) / 10000,
                    margin_balance_change=mdata.get("f3", 0) / 10000,
                    short_balance_change=mdata.get("f8", 0) / 10000,
                    margin_ratio=0,
                )
        
        except Exception as e:
            logger.error(f"Failed to get margin data for {symbol}: {e}")
        
        return None
    
    async def get_longhub_data(self, date: str = None) -> List[LongHubData]:
        """Get dragon tiger list data"""
        try:
            if not date:
                date = datetime.now().strftime("%Y%m%d")
            
            url = f"{self.BASE_URL}/api/qt/stock/longhub/get"
            params = {
                "ut": "fa5fd1943c7b386f172d6893dbfba10b",
                "date": date,
                "fields": "f2,f3,f4,f5,f6,f7,f8,f9,f10,f12,f13,f14",
            }
            
            response = await self.client.get(url, params=params)
            data = response.json()
            
            results = []
            if data.get("data"):
                for item in data["data"]:
                    results.append(LongHubData(
                        symbol=item.get("f2", ""),
                        name=item.get("f3", ""),
                        buy_amount=item.get("f4", 0),
                        sell_amount=item.get("f5", 0),
                        net_amount=item.get("f6", 0),
                        buy_seats=item.get("f12", "").split(",") if item.get("f12") else [],
                        sell_seats=item.get("f13", "").split(",") if item.get("f13") else [],
                        reason=item.get("f14", ""),
                    ))
            
            return results
        
        except Exception as e:
            logger.error(f"Failed to get longhub data: {e}")
            return []
    
    async def get_etf_data(self, symbol: str) -> Optional[ETFData]:
        """Get ETF data"""
        try:
            url = f"{self.BASE_URL}/api/qt/etf/get"
            params = {
                "ut": "fa5fd1943c7b386f172d6893dbfba10b",
                "secid": f"1.{symbol}",
                "fields": "f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12",
            }
            
            response = await self.client.get(url, params=params)
            data = response.json()
            
            if data.get("data"):
                edata = data["data"]
                iopv = edata.get("f8", 0) / 1000
                price = edata.get("f2", 0) / 1000
                premium = (price - iopv) / iopv if iopv > 0 else 0
                
                return ETFData(
                    symbol=symbol,
                    name=edata.get("f3", ""),
                    price=price,
                    iopv=iopv,
                    premium=premium,
                    nav=edata.get("f6", 0) / 1000,
                )
        
        except Exception as e:
            logger.error(f"Failed to get ETF data for {symbol}: {e}")
        
        return None
    
    async def get_ipo_calendar(self, start_date: str, end_date: str) -> List[IPOData]:
        """Get IPO calendar"""
        try:
            url = f"{self.BASE_URL}/api/qt/stock/ipo/get"
            params = {
                "ut": "fa5fd1943c7b386f172d6893dbfba10b",
                "startdate": start_date,
                "enddate": end_date,
                "fields": "f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12",
            }
            
            response = await self.client.get(url, params=params)
            data = response.json()
            
            results = []
            if data.get("data"):
                for item in data["data"]:
                    results.append(IPOData(
                        symbol=item.get("f2", ""),
                        name=item.get("f3", ""),
                        issue_price=item.get("f4", 0),
                        issue_date=item.get("f6", ""),
                        listing_date=item.get("f7", ""),
                        pe=item.get("f8", 0),
                        amount=item.get("f9", 0),
                        shares=item.get("f10", 0),
                    ))
            
            return results
        
        except Exception as e:
            logger.error(f"Failed to get IPO calendar: {e}")
            return []
    
    async def search_stocks(
        self,
        limit_up: bool = False,
        limit_down: bool = False,
        is_st: bool = False,
        sector: str = None,
        limit: int = 50,
    ) -> List[StockQuote]:
        """Search stocks by conditions"""
        try:
            url = f"{self.BASE_URL}/api/qt/clist/get"
            
            filter_map = []
            if limit_up:
                filter_map.append("f62:1")
            if limit_down:
                filter_map.append("f62:2")
            if not is_st:
                filter_map.append("f48:0")
            
            params = {
                "ut": "fa5fd1943c7b386f172d6893dbfba10b",
                "pn": 1,
                "pz": limit,
                "fs": "m:0+t:80,m:0+t:81,m:1+t:23,m:1+t:80",  # All stocks
                "fields": "f2,f3,f4,f12,f13,f14",
                "fltt": 2,
            }
            
            if filter_map:
                params["filter"] = ",".join(filter_map)
            
            response = await self.client.get(url, params=params)
            data = response.json()
            
            results = []
            if data.get("data") and data["data"].get("diff"):
                for item in data["data"]["diff"]:
                    symbol = str(item.get("f12"))
                    results.append(StockQuote(
                        symbol=symbol,
                        name=item.get("f14", ""),
                        price=item.get("f2", 0),
                        change_pct=item.get("f3", 0),
                        volume=0,
                        amount=0,
                        exchange="sh" if item.get("f13") == 1 else "sz",
                    ))
            
            return results
        
        except Exception as e:
            logger.error(f"Failed to search stocks: {e}")
            return []
    
    async def get_market_status(self) -> Dict:
        """Get market trading status"""
        now = datetime.now()
        
        is_weekend = now.weekday() >= 5
        
        hour = now.hour
        minute = now.minute
        
        a_stock_open = False
        if not is_weekend:
            if (hour == 9 and minute >= 30) or (9 < hour < 11) or (hour == 11 and minute <= 30):
                a_stock_open = True
            elif (hour > 13 and hour < 15) or (hour == 15 and minute == 0):
                a_stock_open = True
        
        return {
            "a_stock_open": a_stock_open,
            "is_weekend": is_weekend,
            "timestamp": now,
        }
