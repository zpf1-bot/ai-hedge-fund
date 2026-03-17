from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import List, Optional
from datetime import datetime


@dataclass
class StockQuote:
    """股票行情"""
    symbol: str
    name: str
    price: float
    change_pct: float
    volume: int
    amount: float
    timestamp: datetime
    limit_up: bool = False
    limit_down: bool = False
    is_st: bool = False
    open: float = 0.0
    high: float = 0.0
    low: float = 0.0
    prev_close: float = 0.0


@dataclass
class FinancialReport:
    """财务报表"""
    symbol: str
    report_date: str
    revenue: float
    net_profit: float
    eps: float
    roe: float
    debt_ratio: float
    gross_margin: float = 0.0
    net_margin: float = 0.0


@dataclass
class NorthMoneyFlow:
    """北向资金流向"""
    total_inflow: float
    total_outflow: float
    net_inflow: float
    top_buy_stocks: List[dict]
    top_sell_stocks: List[dict]
    timestamp: datetime


@dataclass
class LongHubData:
    """龙虎榜数据"""
    symbol: str
    name: str
    buy_amount: float
    sell_amount: float
    net_amount: float
    buy_seats: List[str]
    sell_seats: List[str]
    reason: str
    date: str


class CNDataSource(ABC):
    """中国股市数据源抽象类"""

    @abstractmethod
    def get_quote(self, symbol: str) -> StockQuote:
        pass

    @abstractmethod
    def get_quotes(self, symbols: List[str]) -> List[StockQuote]:
        pass

    @abstractmethod
    def get_financial_report(self, symbol: str) -> FinancialReport:
        pass

    @abstractmethod
    def search_stocks(
        self,
        limit_up: bool = False,
        limit_down: bool = False,
        is_st: bool = False,
        sector: Optional[str] = None
    ) -> List[StockQuote]:
        pass

    @abstractmethod
    def get_north_money_flow(self) -> NorthMoneyFlow:
        pass

    @abstractmethod
    def get_longhub_data(self, date: Optional[str] = None) -> List[LongHubData]:
        pass

    @abstractmethod
    def get_realtime_quotes(self, symbols: List[str]) -> List[StockQuote]:
        """获取实时行情"""
        pass
