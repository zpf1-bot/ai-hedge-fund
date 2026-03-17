"""Data sources module"""

from cn_ai_hedge_fund.data_sources.base import DataSource
from cn_ai_hedge_fund.data_sources.eastmoney import EastMoneySource
from cn_ai_hedge_fund.data_sources.factory import DataSourceFactory, get_data_source

__all__ = [
    "DataSource",
    "EastMoneySource",
    "DataSourceFactory",
    "get_data_source",
]
