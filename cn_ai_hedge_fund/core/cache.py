"""Cache layer with Redis"""

import json
import pickle
from typing import Any, Dict, Optional, TypeVar, Union

import redis.asyncio as redis

from cn_ai_hedge_fund.config import settings
from cn_ai_hedge_fund.core.exceptions import CacheError
from cn_ai_hedge_fund.logger import logger

T = TypeVar("T")


class CacheClient:
    """Redis cache client"""
    
    DEFAULT_TTL = {
        "quote": 5,
        "minute_bar": 300,
        "daily_bar": 3600,
        "financial": 86400,
        "north_money": 60,
        "sentiment": 900,
    }
    
    def __init__(self):
        self.redis: Optional[redis.Redis] = None
        self._l1_cache: Dict[str, Any] = {}
        self._l1_max_size = 1000
    
    async def connect(self):
        """Connect to Redis"""
        try:
            self.redis = redis.Redis(
                host=settings.infrastructure.redis.host,
                port=settings.infrastructure.redis.port,
                db=settings.infrastructure.redis.db,
                decode_responses=False,
            )
            await self.redis.ping()
            logger.info("Redis connected successfully")
        except Exception as e:
            logger.warning(f"Redis connection failed: {e}, using memory cache only")
            self.redis = None
    
    async def close(self):
        """Close Redis connection"""
        if self.redis:
            await self.redis.close()
    
    def _serialize(self, value: Any) -> bytes:
        """Serialize value"""
        try:
            return json.dumps(value).encode("utf-8")
        except (TypeError, ValueError):
            return pickle.dumps(value)
    
    def _deserialize(self, value: bytes) -> Any:
        """Deserialize value"""
        try:
            return json.loads(value.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return pickle.loads(value)
    
    async def get(self, key: str) -> Optional[Any]:
        """Get value from cache"""
        l1_key = f"l1:{key}"
        if l1_key in self._l1_cache:
            return self._l1_cache[l1_key]
        
        if not self.redis:
            return None
        
        try:
            value = await self.redis.get(key)
            if value:
                deserialized = self._deserialize(value)
                self._l1_cache[l1_key] = deserialized
                return deserialized
        except Exception as e:
            logger.error(f"Cache get error: {e}")
        
        return None
    
    async def set(self, key: str, value: Any, ttl: Optional[int] = None) -> bool:
        """Set value to cache"""
        l1_key = f"l1:{key}"
        self._l1_cache[l1_key] = value
        
        if len(self._l1_cache) > self._l1_max_size:
            oldest_key = next(iter(self._l1_cache))
            del self._l1_cache[oldest_key]
        
        if not self.redis:
            return True
        
        try:
            serialized = self._serialize(value)
            await self.redis.set(key, serialized, ex=ttl)
            return True
        except Exception as e:
            logger.error(f"Cache set error: {e}")
            return False
    
    async def setex(self, key: str, ttl: int, value: Any) -> bool:
        """Set value with expiration"""
        return await self.set(key, value, ttl)
    
    async def delete(self, key: str) -> bool:
        """Delete key"""
        l1_key = f"l1:{key}"
        if l1_key in self._l1_cache:
            del self._l1_cache[l1_key]
        
        if not self.redis:
            return True
        
        try:
            await self.redis.delete(key)
            return True
        except Exception as e:
            logger.error(f"Cache delete error: {e}")
            return False
    
    async def exists(self, key: str) -> bool:
        """Check if key exists"""
        if f"l1:{key}" in self._l1_cache:
            return True
        
        if not self.redis:
            return False
        
        try:
            return await self.redis.exists(key) > 0
        except Exception as e:
            logger.error(f"Cache exists error: {e}")
            return False
    
    async def get_quote(self, symbol: str) -> Optional[Dict]:
        """Get quote from cache"""
        return await self.get(f"quote:{symbol}")
    
    async def set_quote(self, symbol: str, quote: Dict, ttl: int = None) -> bool:
        """Set quote to cache"""
        return await self.set(f"quote:{symbol}", quote, ttl or self.DEFAULT_TTL["quote"])
    
    async def get_minute_bars(self, symbol: str, interval: str = "1min") -> Optional[list]:
        """Get minute bars from cache"""
        return await self.get(f"minute_bar:{symbol}:{interval}")
    
    async def set_minute_bars(self, symbol: str, bars: list, interval: str = "1min") -> bool:
        """Set minute bars to cache"""
        return await self.set(f"minute_bar:{symbol}:{interval}", bars, self.DEFAULT_TTL["minute_bar"])
    
    async def get_financial(self, symbol: str) -> Optional[Dict]:
        """Get financial data from cache"""
        return await self.get(f"financial:{symbol}")
    
    async def set_financial(self, symbol: str, data: Dict) -> bool:
        """Set financial data to cache"""
        return await self.set(f"financial:{symbol}", data, self.DEFAULT_TTL["financial"])
    
    async def get_north_money(self, symbol: str) -> Optional[Dict]:
        """Get north money flow from cache"""
        return await self.get(f"north_money:{symbol}")
    
    async def set_north_money(self, symbol: str, data: Dict) -> bool:
        """Set north money flow to cache"""
        return await self.set(f"north_money:{symbol}", data, self.DEFAULT_TTL["north_money"])
    
    async def clear_pattern(self, pattern: str):
        """Clear keys matching pattern"""
        l1_keys_to_delete = [k for k in self._l1_cache if k.startswith(f"l1:{pattern}")]
        for key in l1_keys_to_delete:
            del self._l1_cache[key]
        
        if self.redis:
            try:
                keys = []
                async for key in self.redis.scan_iter(match=pattern):
                    keys.append(key)
                if keys:
                    await self.redis.delete(*keys)
            except Exception as e:
                logger.error(f"Cache clear pattern error: {e}")


cache_client = CacheClient()
