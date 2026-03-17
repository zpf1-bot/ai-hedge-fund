"""Fundamental analysis agent"""

from cn_ai_hedge_fund.agents.llm_client import LLMClient
from cn_ai_hedge_fund.core.models import AnalysisResult, FinancialReport, StockQuote
from cn_ai_hedge_fund.data_sources.factory import get_data_source
from cn_ai_hedge_fund.logger import logger


class FundamentalAgent:
    """Fundamental analysis agent"""
    
    def __init__(self, llm_client: LLMClient = None):
        self.llm = llm_client or LLMClient()
        self.data_source = get_data_source()
    
    async def analyze(
        self,
        quote: StockQuote,
        financial: FinancialReport = None,
    ) -> AnalysisResult:
        """Analyze stock fundamentally"""
        
        if not financial:
            financial = await self.data_source.get_financial_report(quote.symbol)
        
        if not financial:
            return AnalysisResult(
                symbol=quote.symbol,
                agent_name="fundamental",
                signal="hold",
                confidence=0.0,
                score=0.5,
                reasoning="无法获取财务数据",
            )
        
        signal, confidence, reasoning = self._analyze_fundamentals(quote, financial)
        score = self._calculate_score(financial)
        
        return AnalysisResult(
            symbol=quote.symbol,
            agent_name="fundamental",
            signal=signal,
            confidence=confidence,
            score=score,
            reasoning=reasoning,
            details={
                "revenue": financial.revenue,
                "net_profit": financial.net_profit,
                "eps": financial.eps,
                "roe": financial.roe,
                "pe": financial.pe,
                "pb": financial.pb,
                "debt_ratio": financial.debt_ratio,
            },
        )
    
    def _analyze_fundamentals(self, quote: StockQuote, financial: FinancialReport) -> tuple:
        """Analyze fundamentals"""
        
        score = 0
        reasons = []
        
        if financial.roe and financial.roe > 15:
            score += 2
            reasons.append(f"ROE {financial.roe:.1f}% 表现优秀")
        elif financial.roe and financial.roe > 10:
            score += 1
            reasons.append(f"ROE {financial.roe:.1f}% 表现良好")
        elif financial.roe and financial.roe > 0:
            reasons.append(f"ROE {financial.roe:.1f}% 表现一般")
        
        if financial.pe and financial.pe > 0:
            if financial.pe < 15:
                score += 2
                reasons.append(f"PE {financial.pe:.1f} 估值偏低")
            elif financial.pe < 30:
                score += 1
                reasons.append(f"PE {financial.pe:.1f} 估值合理")
            else:
                reasons.append(f"PE {financial.pe:.1f} 估值偏高")
        
        if financial.pb and financial.pb > 0:
            if financial.pb < 2:
                score += 2
                reasons.append(f"PB {financial.pb:.1f} 市净率偏低")
            elif financial.pb < 5:
                score += 1
                reasons.append(f"PB {financial.pb:.1f} 市净率合理")
        
        if financial.debt_ratio and financial.debt_ratio < 0.5:
            score += 1
            reasons.append(f"资产负债率 {financial.debt_ratio*100:.1f}% 较低")
        elif financial.debt_ratio and financial.debt_ratio > 0.7:
            reasons.append(f"资产负债率 {financial.debt_ratio*100:.1f}% 较高")
        
        if financial.net_profit and financial.net_profit > 0:
            score += 1
            reasons.append(f"净利润 {financial.net_profit:.1f}亿 盈利为正")
        
        if score >= 6:
            signal = "buy"
            confidence = min(0.7 + score * 0.05, 0.95)
        elif score >= 3:
            signal = "hold"
            confidence = min(0.5 + score * 0.1, 0.8)
        elif score >= 0:
            signal = "hold"
            confidence = 0.5
        else:
            signal = "sell"
            confidence = min(0.6 + abs(score) * 0.1, 0.9)
        
        return signal, confidence, "; ".join(reasons) if reasons else "财务指标无明显信号"
    
    def _calculate_score(self, financial: FinancialReport) -> float:
        """Calculate fundamental score (0-1)"""
        
        score = 0.5
        
        if financial.roe:
            score += (financial.roe / 30) * 0.3
            score = min(score, 0.9)
        
        if financial.pe and financial.pe > 0:
            if financial.pe < 15:
                score += 0.1
            elif financial.pe > 50:
                score -= 0.1
        
        if financial.pb and financial.pb > 0:
            if financial.pb < 2:
                score += 0.1
            elif financial.pb > 10:
                score -= 0.1
        
        if financial.debt_ratio:
            if financial.debt_ratio < 0.5:
                score += 0.1
            elif financial.debt_ratio > 0.7:
                score -= 0.1
        
        if financial.net_profit and financial.net_profit > 0:
            score += 0.1
        
        return max(0.0, min(1.0, score))
