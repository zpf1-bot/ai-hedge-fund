"""Core module - exceptions and constants"""

from typing import Any, Dict, Optional


class HFException(Exception):
    """Base exception for AI Hedge Fund"""
    
    def __init__(self, message: str, code: str = "HF_ERROR", details: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.message = message
        self.code = code
        self.details = details or {}


class DataSourceError(HFException):
    """Data source error"""
    
    def __init__(self, message: str, source: str = "", details: Optional[Dict] = None):
        super().__init__(message, code="DATA_SOURCE_ERROR", details=details)
        self.source = source


class APIError(HFException):
    """API error"""
    
    def __init__(self, message: str, api_name: str = "", status_code: int = 0, details: Optional[Dict] = None):
        super().__init__(message, code="API_ERROR", details=details)
        self.api_name = api_name
        self.status_code = status_code


class AgentError(HFException):
    """Agent execution error"""
    
    def __init__(self, message: str, agent_name: str = "", details: Optional[Dict] = None):
        super().__init__(message, code="AGENT_ERROR", details=details)
        self.agent_name = agent_name


class RiskControlError(HFException):
    """Risk control error"""
    
    def __init__(self, message: str, risk_type: str = "", details: Optional[Dict] = None):
        super().__init__(message, code="RISK_CONTROL_ERROR", details=details)
        self.risk_type = risk_type


class TradingError(HFException):
    """Trading error"""
    
    def __init__(self, message: str, order_id: str = "", details: Optional[Dict] = None):
        super().__init__(message, code="TRADING_ERROR", details=details)
        self.order_id = order_id


class ConfigurationError(HFException):
    """Configuration error"""
    
    def __init__(self, message: str, config_key: str = "", details: Optional[Dict] = None):
        super().__init__(message, code="CONFIG_ERROR", details=details)
        self.config_key = config_key


class CacheError(HFException):
    """Cache error"""
    
    def __init__(self, message: str, key: str = "", details: Optional[Dict] = None):
        super().__init__(message, code="CACHE_ERROR", details=details)
        self.key = key
