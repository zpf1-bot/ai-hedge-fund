"""Data source base class"""

from abc import ABC, abstractmethod
from typing import Dict, List, Optional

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


class DataSource(ABC):
    """Data source abstract base class"""
    
    @abstractmethod
    async def get_quote(self, symbol: str) -> Optional[StockQuote]:
        """Get real-time quote"""
        pass
    
    @abstractmethod
    async def get_quotes(self, symbols: List[str]) -> Dict[str, StockQuote]:
        """Get multiple quotes"""
        pass
    
    @abstractmethod
    async def get_minute_bars(
        self,
        symbol: str,
        interval: str = "1min",
        days: int = 5,
    ) -> List[MinuteBar]:
        """Get minute bars"""
        pass
    
    @abstractmethod
    async def get_daily_bars(
        self,
        symbol: str,
        start_date: str = None,
        end_date: str = None,
        limit: int = 100,
    ) -> List[DailyBar]:
        """Get daily bars"""
        pass
    
    @abstractmethod
    async def get_order_book(self, symbol: str) -> Optional[OrderBook]:
        """Get order book (10 levels)"""
        pass
    
    @abstractmethod
    async def get_financial_report(
        self,
        symbol: str,
        report_type: str = "annual",
    ) -> Optional[FinancialReport]:
        """Get financial report"""
        pass
    
    @abstractmethod
    async def get_north_money_flow(self, symbol: str = None) -> List[NorthMoneyFlow]:
        """Get northbound money flow"""
        pass
    
    @abstractmethod
    async def get_main_money_flow(self, symbol: str) -> Dict:
        """Get main money flow"""
        pass
    
    @abstractmethod
    async def get_margin_data(self, symbol: str) -> Optional[MarginData]:
        """Get margin trading data"""
        pass
    
    @abstractmethod
    async def get_longhub_data(self, date: str = None) -> List[LongHubData]:
        """Get dragon tiger list data"""
        pass
    
    @abstractmethod
    async def get_etf_data(self, symbol: str) -> Optional[ETFData]:
        """Get ETF data"""
        pass
    
    @abstractmethod
    async def get_ipo_calendar(self, start_date: str, end_date: str) -> List[IPOData]:
        """Get IPO calendar"""
        pass
    
    @abstractmethod
    async def search_stocks(
        self,
        limit_up: bool = False,
        limit_down: bool = False,
        is_st: bool = False,
        sector: str = None,
        limit: int = 50,
    ) -> List[StockQuote]:
        """Search stocks by conditions"""
        pass
    
    @abstractmethod
    async def get_market_status(self) -> Dict:
        """Get market trading status"""
        pass
