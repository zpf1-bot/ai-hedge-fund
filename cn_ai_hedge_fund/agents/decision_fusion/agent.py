"""Decision fusion agent"""

from typing import Any, Dict, List

from cn_ai_hedge_fund.agents.llm_client import LLMClient
from cn_ai_hedge_fund.config import settings
from cn_ai_hedge_fund.core.models import AnalysisResult, RiskResult, StockQuote, TradeSignal
from cn_ai_hedge_fund.logger import logger


class DecisionFusionAgent:
    """Decision fusion agent - combines multiple agent signals"""
    
    def __init__(self, llm_client: LLMClient = None):
        self.llm = llm_client or LLMClient()
        self.agent_weights = {
            "technical": settings.agents.technical.get("weight", 0.15),
            "fundamental": settings.agents.fundamental.get("weight", 0.30),
            "money_flow": settings.agents.money_flow.get("weight", 0.20),
            "sentiment": settings.agents.sentiment.get("weight", 0.15),
            "industry": settings.agents.industry.get("weight", 0.10),
        }
    
    def fuse(
        self,
        quote: StockQuote,
        analysis_results: Dict[str, AnalysisResult],
        risk_result: RiskResult = None,
    ) -> TradeSignal:
        """Fuse multiple agent results into final signal"""
        
        if not analysis_results:
            return TradeSignal(
                symbol=quote.symbol,
                action="hold",
                price=quote.price,
                confidence=0.0,
                reasoning="无分析结果",
            )
        
        if risk_result and not risk_result.passed:
            return TradeSignal(
                symbol=quote.symbol,
                action="hold",
                price=quote.price,
                confidence=0.0,
                reasoning=f"风控拦截：{risk_result.block_reason}",
            )
        
        weighted_score = 0.0
        total_weight = 0.0
        signals = []
        
        for agent_name, result in analysis_results.items():
            weight = self.agent_weights.get(agent_name, 0.1)
            
            signal_score = self._signal_to_score(result.signal)
            
            weighted_score += signal_score * weight * result.confidence
            total_weight += weight * result.confidence
            
            signals.append({
                "agent": agent_name,
                "signal": result.signal,
                "score": signal_score,
                "confidence": result.confidence,
                "reasoning": result.reasoning,
            })
        
        if total_weight > 0:
            final_score = weighted_score / total_weight
        else:
            final_score = 0.5
        
        action, confidence = self._score_to_action(final_score)
        
        reasoning_parts = [s["reasoning"] for s in signals[:3]]
        reasoning = f"综合得分:{final_score:.2f} | " + "; ".join(reasoning_parts[:3])
        
        target_price = None
        stop_loss = None
        
        if action == "buy":
            target_price = quote.price * 1.15
            stop_loss = quote.price * 0.93
        elif action == "sell":
            target_price = quote.price * 0.85
            stop_loss = quote.price * 1.07
        
        return TradeSignal(
            symbol=quote.symbol,
            action=action,
            price=quote.price,
            confidence=confidence,
            reasoning=reasoning,
            target_price=target_price,
            stop_loss=stop_loss,
        )
    
    def _signal_to_score(self, signal: str) -> float:
        """Convert signal to score"""
        if signal == "buy":
            return 1.0
        elif signal == "sell":
            return 0.0
        else:
            return 0.5
    
    def _score_to_action(self, score: float) -> tuple:
        """Convert score to action"""
        if score >= 0.7:
            return "buy", min(score, 0.95)
        elif score <= 0.3:
            return "sell", min(1 - score, 0.95)
        else:
            return "hold", abs(score - 0.5) * 2
    
    async def analyze_with_llm(
        self,
        quote: StockQuote,
        analysis_results: Dict[str, AnalysisResult],
    ) -> TradeSignal:
        """Use LLM to make final decision"""
        
        prompt = self._build_prompt(quote, analysis_results)
        
        messages = [
            {"role": "system", "content": "你是一个专业的中国股市分析师，请根据多维度分析结果给出最终投资建议。"},
            {"role": "user", "content": prompt},
        ]
        
        try:
            response = await self.llm.chat(messages)
            
            signal = "hold"
            confidence = 0.5
            reasoning = response
            
            if "买入" in response or "建议买入" in response or "看涨" in response:
                signal = "buy"
                confidence = 0.8
            elif "卖出" in response or "建议卖出" in response or "看跌" in response:
                signal = "sell"
                confidence = 0.8
            elif "持有" in response or "观望" in response or "中性" in response:
                signal = "hold"
                confidence = 0.6
            
            return TradeSignal(
                symbol=quote.symbol,
                action=signal,
                price=quote.price,
                confidence=confidence,
                reasoning=response[:200],
            )
        
        except Exception as e:
            logger.error(f"LLM decision fusion failed: {e}")
            return self.fuse(quote, analysis_results)
    
    def _build_prompt(
        self,
        quote: StockQuote,
        analysis_results: Dict[str, AnalysisResult],
    ) -> str:
        """Build prompt for LLM"""
        
        prompt = f"""请分析以下股票并给出最终投资建议：

股票：{quote.symbol} {quote.name}
当前价格：{quote.price}
涨跌幅：{quote.change_pct}%

"""
        
        for agent_name, result in analysis_results.items():
            prompt += f"""
{agent_name}分析：
- 信号：{result.signal}
- 置信度：{result.confidence}
- 分析：{result.reasoning}
"""
        
        prompt += """
请给出：
1. 最终投资建议（买入/卖出/持有）
2. 置信度（0-1）
3. 简短理由

注意中国股市的特殊规则：
- A股有10%涨跌幅限制（ST股5%，科创板20%）
- T+1交易制度当日买入不能卖出
- 涨跌停时流动性风险
"""
        return prompt
    
    def rank_signals(
        self,
        signals: List[TradeSignal],
        top_n: int = 5,
    ) -> List[TradeSignal]:
        """Rank and filter signals"""
        
        buy_signals = [s for s in signals if s.action == "buy"]
        buy_signals.sort(key=lambda x: x.confidence, reverse=True)
        
        return buy_signals[:top_n]
