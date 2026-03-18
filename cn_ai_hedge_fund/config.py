"""Configuration management"""

import os
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml
from pydantic import Field
from pydantic_settings import BaseSettings


class AppConfig(BaseSettings):
    name: str = "CN AI Hedge Fund"
    version: str = "1.0.0"
    env: str = "development"


class DataSourceConfig(BaseSettings):
    sources: List[Dict[str, Any]] = Field(default_factory=list)


class LLMConfig(BaseSettings):
    provider: str = "minimax"
    api_key: str = Field(default="")
    base_url: str = "https://api.minimax.chat/v1"
    model: str = "abab6.5s-chat"
    temperature: float = 0.7
    max_tokens: int = 2000
    
    class Config:
        env_prefix = "LLM_"


class AgentConfig(BaseSettings):
    technical: Dict[str, Any] = {"enabled": True, "weight": 0.15}
    fundamental: Dict[str, Any] = {"enabled": True, "weight": 0.30}
    money_flow: Dict[str, Any] = {"enabled": True, "weight": 0.20}
    sentiment: Dict[str, Any] = {"enabled": True, "weight": 0.15}
    industry: Dict[str, Any] = {"enabled": True, "weight": 0.10}
    risk: Dict[str, Any] = {"enabled": True, "veto_power": True}


class RiskConfig(BaseSettings):
    max_position_pct: float = 0.20
    max_industry_pct: float = 0.40
    max_portfolio_stocks: int = 8
    stop_loss_pct: float = 0.07
    take_profit_pct: float = 0.15
    exclude_st: bool = True
    exclude_new_stock_days: int = 90
    limit_up_normal: float = 0.10
    limit_up_st: float = 0.05
    limit_up_kc: float = 0.20


class TradingConfig(BaseSettings):
    mode: str = "simulation"
    broker: str = "xueqiu"
    initial_capital: float = 1000000
    commission: float = 0.0003
    stamp_duty: float = 0.001


class RedisConfig(BaseSettings):
    host: str = "localhost"
    port: int = 6379
    db: int = 0


class KafkaConfig(BaseSettings):
    servers: List[str] = Field(default_factory=lambda: ["localhost:9092"])


class MySQLConfig(BaseSettings):
    host: str = "localhost"
    port: int = 3306
    database: str = "cn_hf"
    username: str = "root"
    password: str = ""


class InfrastructureConfig(BaseSettings):
    redis: RedisConfig = Field(default_factory=RedisConfig)
    kafka: KafkaConfig = Field(default_factory=KafkaConfig)
    mysql: MySQLConfig = Field(default_factory=MySQLConfig)


class MonitoringConfig(BaseSettings):
    enabled: bool = True
    prometheus_port: int = 9090
    alert_webhook: str = ""


class Settings(BaseSettings):
    app: AppConfig = Field(default_factory=AppConfig)
    data: DataSourceConfig = Field(default_factory=DataSourceConfig)
    llm: LLMConfig = Field(default_factory=LLMConfig)
    agents: AgentConfig = Field(default_factory=AgentConfig)
    risk: RiskConfig = Field(default_factory=RiskConfig)
    trading: TradingConfig = Field(default_factory=TradingConfig)
    infrastructure: InfrastructureConfig = Field(default_factory=InfrastructureConfig)
    monitoring: MonitoringConfig = Field(default_factory=MonitoringConfig)

    class Config:
        env_file = ".env"
        env_nested_delimiter = "__"


def load_config(config_path: Optional[str] = None) -> Settings:
    """Load configuration from YAML file"""
    if config_path is None:
        config_path = Path(__file__).parent / "config.yaml"
    
    config_dict: Dict[str, Any] = {}
    
    if Path(config_path).exists():
        with open(config_path, "r", encoding="utf-8") as f:
            config_dict = yaml.safe_load(f) or {}
    
    # Load from environment variables (higher priority)
    if os.getenv("LLM_API_KEY"):
        if "llm" not in config_dict:
            config_dict["llm"] = {}
        config_dict["llm"]["api_key"] = os.getenv("LLM_API_KEY")
    
    if os.getenv("TUSHARE_TOKEN"):
        if "data" not in config_dict:
            config_dict["data"] = {}
        config_dict["data"]["tushare_token"] = os.getenv("TUSHARE_TOKEN")
    
    return Settings(**config_dict)


settings = load_config()
