"""Money flow agent"""

from cn_ai_hedge_fund.agents.llm_client import LLMClient
from cn_ai_hedge_fund.core.models import AnalysisResult, LongHubData, MarginData, StockQuote
from cn_ai_hedge_fund.data_sources.factory import get_data_source
from cn_ai_hedge_fund.logger import logger


class MoneyFlowAgent:
    """Money flow analysis agent"""
    
    def __init__(self, llm_client: LLMClient = None):
        self.llm = llm_client or LLMClient()
        self.data_source = get_data_source()
    
    async def analyze(
        self,
        quote: StockQuote,
    ) -> AnalysisResult:
        """Analyze money flow"""
        
        north_flows = await self.data_source.get_north_money_flow(quote.symbol)
        main_flow = await self.data_source.get_main_money_flow(quote.symbol)
        margin_data = await self.data_source.get_margin_data(quote.symbol)
        
        signal, confidence, reasoning, score = self._analyze_money_flow(
            quote, north_flows, main_flow, margin_data
        )
        
        return AnalysisResult(
            symbol=quote.symbol,
            agent_name="money_flow",
            signal=signal,
            confidence=confidence,
            score=score,
            reasoning=reasoning,
            details={
                "north_flow": north_flows,
                "main_flow": main_flow,
                "margin_data": margin_data,
            },
        )
    
    def _analyze_money_flow(
        self,
        quote: StockQuote,
        north_flows: list,
        main_flow: dict,
        margin_data: MarginData,
    ) -> tuple:
        """Analyze money flow data"""
        
        score = 0.5
        reasons = []
        
        if north_flows and len(north_flows) > 0:
            latest = north_flows[0]
            if latest.net_inflow > 0:
                score += 0.2
                reasons.append(f"北向资金净流入 {latest.net_inflow:.2f}亿")
            else:
                score -= 0.2
                reasons.append(f"北向资金净流出 {abs(latest.net_inflow):.2f}亿")
            
            if north_flows[-1].net_inflow > 0 and north_flows[0].net_inflow > 0:
                score += 0.1
                reasons.append("北向资金连续净流入")
        
        if main_flow:
            if "daykline" in main_flow and main_flow["daykline"]:
                latest_main = main_flow["daykline"][0]
                net_inflow = latest_main.get("f7", 0)
                
                if net_inflow > 0:
                    score += 0.2
                    reasons.append(f"主力资金净流入")
                else:
                    score -= 0.2
                    reasons.append(f"主力资金净流出")
        
        if margin_data:
            if margin_data.margin_balance > margin_data.short_balance:
                score += 0.15
                reasons.append("融资余额大于融券余额")
            
            if margin_data.margin_balance_change > 0:
                score += 0.1
                reasons.append("融资余额增加")
            
            if margin_data.short_balance_change > 0:
                score -= 0.1
                reasons.append("融券余额增加")
        
        score = max(0.0, min(1.0, score))
        
        if score >= 0.7:
            signal = "buy"
            confidence = score
        elif score <= 0.3:
            signal = "sell"
            confidence = 1 - score
        else:
            signal = "hold"
            confidence = abs(score - 0.5) * 2
        
        reasoning = "; ".join(reasons) if reasons else "资金面无明显信号"
        
        return signal, confidence, reasoning, score
    
    async def find_north_money_targets(self, min_days: int = 3, limit: int = 10) -> list:
        """Find stocks with continuous north money inflow"""
        
        north_flows = await self.data_source.get_north_money_flow()
        
        targets = []
        for flow in north_flows:
            if flow.continuous_days >= min_days:
                targets.append(flow)
        
        return targets[:limit]
    
    async def find_margin_targets(self, limit: int = 10) -> list:
        """Find stocks with margin trading opportunities"""
        
        quotes = await self.data_source.search_stocks(limit=50)
        
        targets = []
        for quote in quotes:
            margin_data = await self.data_source.get_margin_data(quote.symbol)
            
            if margin_data and margin_data.margin_balance > margin_data.short_balance:
                if margin_data.margin_balance_change > 0:
                    targets.append({
                        "symbol": quote.symbol,
                        "name": quote.name,
                        "margin_balance": margin_data.margin_balance,
                        "change": margin_data.margin_balance_change,
                    })
        
        return targets[:limit]
