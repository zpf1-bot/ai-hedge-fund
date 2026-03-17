"""Technical analysis agent"""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional

import numpy as np
import pandas as pd

from cn_ai_hedge_fund.agents.llm_client import LLMClient
from cn_ai_hedge_fund.core.models import AnalysisResult, DailyBar, MinuteBar, StockQuote
from cn_ai_hedge_fund.data_sources.factory import get_data_source
from cn_ai_hedge_fund.logger import logger


@dataclass
class TechnicalIndicators:
    """Technical indicators calculator"""
    
    @staticmethod
    def ma(data: List[DailyBar], period: int) -> Dict[str, float]:
        """Calculate moving average"""
        if len(data) < period:
            return {"value": 0.0, "signal": "neutral"}
        
        closes = [d.close for d in data]
        ma_value = np.mean(closes[-period:])
        
        current_price = closes[-1]
        signal = "bullish" if current_price > ma_value else "bearish"
        
        return {"value": ma_value, "signal": signal}
    
    @staticmethod
    def ema(data: List[DailyBar], period: int) -> Dict[str, float]:
        """Calculate exponential moving average"""
        if len(data) < period:
            return {"value": 0.0}
        
        closes = pd.Series([d.close for d in data])
        ema_value = closes.ewm(span=period, adjust=False).mean().iloc[-1]
        
        return {"value": ema_value}
    
    @staticmethod
    def macd(data: List[DailyBar], fast: int = 12, slow: int = 26, signal: int = 9) -> Dict[str, Any]:
        """Calculate MACD"""
        if len(data) < slow:
            return {"value": 0.0, "signal": 0.0, "histogram": 0.0}
        
        closes = pd.Series([d.close for d in data])
        
        ema_fast = closes.ewm(span=fast, adjust=False).mean()
        ema_slow = closes.ewm(span=slow, adjust=False).mean()
        
        macd_line = ema_fast - ema_slow
        signal_line = macd_line.ewm(span=signal, adjust=False).mean()
        histogram = macd_line - signal_line
        
        return {
            "value": macd_line.iloc[-1],
            "signal": signal_line.iloc[-1],
            "histogram": histogram.iloc[-1],
        }
    
    @staticmethod
    def kdj(data: List[DailyBar], period: int = 9) -> Dict[str, float]:
        """Calculate KDJ"""
        if len(data) < period:
            return {"k": 50.0, "d": 50.0, "j": 50.0}
        
        highs = [d.high for d in data]
        lows = [d.low for d in data]
        closes = [d.close for d in data]
        
        rsv = []
        for i in range(len(closes)):
            if i < period - 1:
                rsv.append(50.0)
            else:
                high_n = max(highs[i - period + 1:i + 1])
                low_n = min(lows[i - period + 1:i + 1])
                
                if high_n == low_n:
                    rsv.append(50.0)
                else:
                    rsv.append((closes[i] - low_n) / (high_n - low_n) * 100)
        
        k = pd.Series(rsv).ewm(com=2, adjust=False).mean().iloc[-1]
        d = k.ewm(com=2, adjust=False).mean().iloc[-1] if isinstance(k, pd.Series) else k
        j = 3 * k - 2 * d if isinstance(k, (int, float)) else 3 * k.iloc[-1] - 2 * d.iloc[-1]
        
        return {"k": k, "d": d, "j": j}
    
    @staticmethod
    def boll(data: List[DailyBar], period: int = 20, std_dev: int = 2) -> Dict[str, float]:
        """Calculate Bollinger Bands"""
        if len(data) < period:
            return {"upper": 0.0, "middle": 0.0, "lower": 0.0}
        
        closes = pd.Series([d.close for d in data])
        
        middle = closes.rolling(window=period).mean()
        std = closes.rolling(window=period).std()
        
        upper = middle + std_dev * std
        lower = middle - std_dev * std
        
        return {
            "upper": upper.iloc[-1],
            "middle": middle.iloc[-1],
            "lower": lower.iloc[-1],
        }
    
    @staticmethod
    def volume_ratio(data: List[DailyBar], period: int = 5) -> float:
        """Calculate volume ratio"""
        if len(data) < period:
            return 1.0
        
        volumes = [d.volume for d in data]
        avg_volume = np.mean(volumes[-period:])
        
        if avg_volume == 0:
            return 1.0
        
        return volumes[-1] / avg_volume
    
    @staticmethod
    def rsi(data: List[DailyBar], period: int = 14) -> Dict[str, float]:
        """Calculate RSI"""
        if len(data) < period + 1:
            return {"value": 50.0}
        
        closes = pd.Series([d.close for d in data])
        deltas = closes.diff()
        
        gain = deltas.where(deltas > 0, 0)
        loss = -deltas.where(deltas < 0, 0)
        
        avg_gain = gain.rolling(window=period).mean()
        avg_loss = loss.rolling(window=period).mean()
        
        rs = avg_gain / avg_loss
        rsi = 100 - (100 / (1 + rs))
        
        return {"value": rsi.iloc[-1]}
    
    @staticmethod
    def recognize_pattern(data: List[DailyBar]) -> str:
        """Recognize candlestick pattern (simplified)"""
        if len(data) < 3:
            return "neutral"
        
        last = data[-1]
        
        if last.close > last.open and last.close > data[-2].close:
            return "bullish_engulfing"
        elif last.close < last.open and last.close < data[-2].close:
            return "bearish_engulfing"
        elif abs(last.close - last.open) / last.open < 0.005:
            return "doji"
        else:
            return "neutral"


class TechnicalAgent:
    """Technical analysis agent"""
    
    def __init__(self, llm_client: LLMClient = None):
        self.llm = llm_client or LLMClient()
        self.data_source = get_data_source()
        self.indicators = TechnicalIndicators()
    
    async def analyze(
        self,
        quote: StockQuote,
        minute_bars: List[MinuteBar] = None,
        daily_bars: List[DailyBar] = None,
    ) -> AnalysisResult:
        """Analyze stock technically"""
        
        if not daily_bars:
            daily_bars = await self.data_source.get_daily_bars(quote.symbol, limit=60)
        
        if not minute_bars:
            minute_bars = await self.data_source.get_minute_bars(quote.symbol, "5min", days=5)
        
        ma5 = self.indicators.ma(daily_bars, 5)
        ma10 = self.indicators.ma(daily_bars, 10)
        ma20 = self.indicators.ma(daily_bars, 20)
        macd = self.indicators.macd(daily_bars)
        kdj = self.indicators.kdj(daily_bars)
        boll = self.indicators.boll(daily_bars)
        volume_ratio = self.indicators.volume_ratio(daily_bars)
        rsi = self.indicators.rsi(daily_bars)
        pattern = self.indicators.recognize_pattern(daily_bars)
        
        signal, confidence, reasoning = self._generate_signal(
            quote, ma5, ma10, ma20, macd, kdj, boll, volume_ratio, rsi, pattern
        )
        
        score = self._calculate_score(
            quote.change_pct, ma5, ma10, ma20, macd, kdj, boll, volume_ratio, rsi
        )
        
        return AnalysisResult(
            symbol=quote.symbol,
            agent_name="technical",
            signal=signal,
            confidence=confidence,
            score=score,
            reasoning=reasoning,
            details={
                "ma5": ma5,
                "ma10": ma10,
                "ma20": ma20,
                "macd": macd,
                "kdj": kdj,
                "boll": boll,
                "volume_ratio": volume_ratio,
                "rsi": rsi,
                "pattern": pattern,
            },
        )
    
    def _generate_signal(
        self,
        quote: StockQuote,
        ma5: Dict,
        ma10: Dict,
        ma20: Dict,
        macd: Dict,
        kdj: Dict,
        boll: Dict,
        volume_ratio: float,
        rsi: Dict,
        pattern: str,
    ) -> tuple:
        """Generate trading signal based on technical indicators"""
        
        bullish_count = 0
        bearish_count = 0
        
        if quote.price > ma5["value"]:
            bullish_count += 1
        else:
            bearish_count += 1
        
        if quote.price > ma10["value"]:
            bullish_count += 1
        else:
            bearish_count += 1
        
        if macd.get("histogram", 0) > 0:
            bullish_count += 1
        else:
            bearish_count += 1
        
        if kdj.get("k", 50) > kdj.get("d", 50):
            bullish_count += 1
        else:
            bearish_count += 1
        
        if quote.price > boll.get("middle", 0):
            bullish_count += 1
        else:
            bearish_count += 1
        
        if volume_ratio > 1.5:
            bullish_count += 1
        
        if rsi.get("value", 50) > 70:
            bearish_count += 2
        elif rsi.get("value", 50) < 30:
            bullish_count += 2
        
        if pattern in ["bullish_engulfing"]:
            bullish_count += 2
        elif pattern in ["bearish_engulfing"]:
            bearish_count += 2
        
        total = bullish_count + bearish_count
        if total == 0:
            return "hold", 0.5, "技术指标信号不明显"
        
        bullish_ratio = bullish_count / total
        
        if bullish_ratio >= 0.7:
            signal = "buy"
            confidence = min(bullish_ratio, 0.9)
            reasoning = f"技术面看涨，{bullish_count}/{total}项指标偏多"
        elif bullish_ratio <= 0.3:
            signal = "sell"
            confidence = min(bullish_ratio, 0.9)
            reasoning = f"技术面看跌，{bearish_count}/{total}项指标偏空"
        else:
            signal = "hold"
            confidence = 1 - abs(bullish_ratio - 0.5) * 2
            reasoning = f"技术面中性，{bullish_count}/{total}项指标偏多"
        
        return signal, confidence, reasoning
    
    def _calculate_score(
        self,
        change_pct: float,
        ma5: Dict,
        ma10: Dict,
        ma20: Dict,
        macd: Dict,
        kdj: Dict,
        boll: Dict,
        volume_ratio: float,
        rsi: Dict,
    ) -> float:
        """Calculate technical score (0-1)"""
        
        score = 0.5
        
        if change_pct > 0:
            score += 0.1
        else:
            score -= 0.1
        
        if ma5["signal"] == "bullish":
            score += 0.1
        elif ma5["signal"] == "bearish":
            score -= 0.1
        
        if macd.get("histogram", 0) > 0:
            score += 0.1
        else:
            score -= 0.1
        
        if kdj.get("k", 50) > kdj.get("d", 50):
            score += 0.1
        
        if volume_ratio > 1.5:
            score += 0.1
        
        rsi_value = rsi.get("value", 50)
        if 30 < rsi_value < 70:
            pass
        elif rsi_value < 30:
            score += 0.1
        elif rsi_value > 70:
            score -= 0.1
        
        return max(0.0, min(1.0, score))
