"""Data models"""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional


@dataclass
class StockQuote:
    """股票行情"""
    symbol: str
    name: str
    price: float
    change_pct: float
    volume: int
    amount: float
    timestamp: datetime = field(default_factory=datetime.now)
    open: float = 0.0
    high: float = 0.0
    low: float = 0.0
    prev_close: float = 0.0
    limit_up: bool = False
    limit_down: bool = False
    is_st: bool = False
    is_halted: bool = False
    exchange: str = "sh"
    market_type: str = "a_share"


@dataclass
class MinuteBar:
    """分钟K线"""
    symbol: str
    timestamp: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int
    amount: float
    interval: str = "1min"


@dataclass
class DailyBar:
    """日K线"""
    symbol: str
    date: str
    open: float
    high: float
    low: float
    close: float
    volume: int
    amount: float
    turnover_rate: float = 0.0


@dataclass
class OrderBook:
    """盘口数据"""
    symbol: str
    bids: List[Dict[str, Any]] = field(default_factory=list)
    asks: List[Dict[str, Any]] = field(default_factory=list)
    timestamp: datetime = field(default_factory=datetime.now)


@dataclass
class FinancialReport:
    """财务报表"""
    symbol: str
    report_date: str
    revenue: float = 0.0
    net_profit: float = 0.0
    eps: float = 0.0
    roe: float = 0.0
    debt_ratio: float = 0.0
    gross_margin: float = 0.0
    net_margin: float = 0.0
    pe: float = 0.0
    pb: float = 0.0
    market_cap: float = 0.0


@dataclass
class NorthMoneyFlow:
    """北向资金流向"""
    symbol: str
    name: str
    net_inflow: float
    direction: str
    continuous_days: int
    timestamp: datetime = field(default_factory=datetime.now)


@dataclass
class MarginData:
    """融资融券数据"""
    symbol: str
    margin_balance: float
    short_balance: float
    margin_balance_change: float
    short_balance_change: float
    margin_ratio: float
    timestamp: datetime = field(default_factory=datetime.now)


@dataclass
class LongHubData:
    """龙虎榜数据"""
    symbol: str
    name: str
    buy_amount: float
    sell_amount: float
    net_amount: float
    buy_seats: List[str] = field(default_factory=list)
    sell_seats: List[str] = field(default_factory=list)
    reason: str = ""
    timestamp: datetime = field(default_factory=datetime.now)


@dataclass
class ETFData:
    """ETF数据"""
    symbol: str
    name: str
    price: float
    iopv: float
    premium: float
    nav: float
    timestamp: datetime = field(default_factory=datetime.now)


@dataclass
class IPOData:
    """新股数据"""
    symbol: str
    name: str
    issue_price: float
    issue_date: str
    listing_date: str
    pe: float
    amount: float
    shares: int


@dataclass
class AnalysisResult:
    """分析结果"""
    symbol: str
    agent_name: str
    signal: str
    confidence: float
    score: float
    reasoning: str
    details: Dict[str, Any] = field(default_factory=dict)
    timestamp: datetime = field(default_factory=datetime.now)


@dataclass
class TradeSignal:
    """交易信号"""
    symbol: str
    action: str
    price: float
    confidence: float
    reasoning: str
    target_price: Optional[float] = None
    stop_loss: Optional[float] = None
    timestamp: datetime = field(default_factory=datetime.now)


@dataclass
class Order:
    """订单"""
    order_id: str = ""
    symbol: str = ""
    side: str = "buy"
    order_type: str = "market"
    quantity: int = 0
    price: Optional[float] = None
    status: str = "pending"
    filled_quantity: int = 0
    filled_price: Optional[float] = None
    created_at: datetime = field(default_factory=datetime.now)
    updated_at: datetime = field(default_factory=datetime.now)


@dataclass
class Position:
    """持仓"""
    symbol: str
    name: str
    quantity: int
    avg_cost: float
    current_price: float
    market_value: float
    unrealized_pnl: float
    unrealized_pct: float
    buy_date: str = ""
    exchange: str = "sh"


@dataclass
class Portfolio:
    """组合"""
    total_value: float
    cash: float
    positions: List[Position] = field(default_factory=list)
    total_cost: float = 0.0
    total_pnl: float = 0.0
    total_pnl_pct: float = 0.0
    timestamp: datetime = field(default_factory=datetime.now)


@dataclass
class RiskCheck:
    """风险检查结果"""
    passed: bool
    check_type: str
    message: str
    details: Dict[str, Any] = field(default_factory=dict)


@dataclass
class RiskResult:
    """风险评估结果"""
    symbol: str
    passed: bool
    risk_level: str
    checks: List[RiskCheck] = field(default_factory=list)
    block_reason: str = ""
