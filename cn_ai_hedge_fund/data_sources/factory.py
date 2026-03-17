"""Data source factory"""

from typing import Dict, Optional

from cn_ai_hedge_fund.config import settings
from cn_ai_hedge_fund.core.exceptions import ConfigurationError
from cn_ai_hedge_fund.data_sources.base import DataSource
from cn_ai_hedge_fund.data_sources.eastmoney import EastMoneySource
from cn_ai_hedge_fund.logger import logger


class DataSourceFactory:
    """Data source factory"""
    
    _sources: Dict[str, DataSource] = {}
    
    @classmethod
    def get_source(cls, name: str = None) -> Optional[DataSource]:
        """Get data source by name"""
        if name is None:
            enabled_sources = [s["name"] for s in settings.data.sources if s.get("enabled")]
            if enabled_sources:
                name = enabled_sources[0]
            else:
                name = "eastmoney"
        
        if name in cls._sources:
            return cls._sources[name]
        
        source = cls._create_source(name)
        if source:
            cls._sources[name] = source
            logger.info(f"Created data source: {name}")
        
        return source
    
    @classmethod
    def _create_source(cls, name: str) -> Optional[DataSource]:
        """Create data source instance"""
        if name == "eastmoney":
            return EastMoneySource()
        
        logger.warning(f"Unknown data source: {name}")
        return None
    
    @classmethod
    def get_all_sources(cls) -> Dict[str, DataSource]:
        """Get all enabled data sources"""
        sources = {}
        for source_config in settings.data.sources:
            if source_config.get("enabled"):
                name = source_config["name"]
                source = cls.get_source(name)
                if source:
                    sources[name] = source
        return sources
    
    @classmethod
    async def close_all(cls):
        """Close all data sources"""
        for source in cls._sources.values():
            if hasattr(source, "close"):
                await source.close()
        cls._sources.clear()


def get_data_source(name: str = None) -> DataSource:
    """Get data source helper function"""
    return DataSourceFactory.get_source(name)
