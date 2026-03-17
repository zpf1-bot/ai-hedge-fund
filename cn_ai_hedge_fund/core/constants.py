"""Constants"""

from enum import Enum


class MarketType(Enum):
    """市场类型"""
    A_SHARE = "a_share"       # A股
    HK_STOCK = "hk_stock"     # 港股
    US_STOCK = "us_stock"     # 美股
    ETF = "etf"               # ETF
    FUTURES = "futures"       # 期货


class StockExchange(Enum):
    """证券交易所"""
    SHANGHAI = "sh"   # 上海
    SHENZHEN = "sz"   # 深圳
    BEIJING = "bj"    # 北京
    HONGKONG = "hk"  # 港交所


class TradeAction(Enum):
    """交易动作"""
    BUY = "buy"
    SELL = "sell"
    HOLD = "hold"


class OrderType(Enum):
    """订单类型"""
    MARKET = "market"   # 市价
    LIMIT = "limit"     # 限价


class OrderStatus(Enum):
    """订单状态"""
    PENDING = "pending"
    SUBMITTED = "submitted"
    PARTIAL_FILLED = "partial_filled"
    FILLED = "filled"
    CANCELLED = "cancelled"
    REJECTED = "rejected"
    FAILED = "failed"


class TimeFrame(Enum):
    """时间周期"""
    MIN_1 = "1min"
    MIN_5 = "5min"
    MIN_15 = "15min"
    MIN_30 = "30min"
    MIN_60 = "60min"
    DAILY = "daily"
    WEEKLY = "weekly"
    MONTHLY = "monthly"


class SignalType(Enum):
    """信号类型"""
    TECHNICAL = "technical"
    FUNDAMENTAL = "fundamental"
    MONEY_FLOW = "money_flow"
    SENTIMENT = "sentiment"
    INDUSTRY = "industry"
    COMPOSITE = "composite"


class RiskLevel(Enum):
    """风险等级"""
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


STOCK_CODE_PREFIX = {
    "6": ("sh", MarketType.A_SHARE),     # 上海主板
    "0": ("sz", MarketType.A_SHARE),     # 深圳主板
    "3": ("sz", MarketType.A_SHARE),     # 创业板
    "8": ("bj", MarketType.A_SHARE),     # 北京交所
    "4": ("bj", MarketType.A_SHARE),     # 北京交所
    "688": ("sh", MarketType.A_SHARE),   # 科创板
    "30": ("sz", MarketType.A_SHARE),    # 创业板
    "00700": ("hk", MarketType.HK_STOCK),
    "09988": ("hk", MarketType.HK_STOCK),
}


LIMIT_UP_PCT = {
    "default": 0.10,
    "st": 0.05,
    "kc": 0.20,
    "chinesext": 0.20,
}

LIMIT_DOWN_PCT = {
    "default": -0.10,
    "st": -0.05,
    "kc": -0.20,
    "chinesext": -0.20,
}


TRADING_TIME = {
    "a_stock": {
        "morning": ("09:30", "11:30"),
        "afternoon": ("13:00", "15:00"),
        "pre_market": ("09:15", "09:25"),
    },
    "hk_stock": {
        "morning": ("09:30", "12:00"),
        "afternoon": ("13:00", "16:00"),
    },
}
