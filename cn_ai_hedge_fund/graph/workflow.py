"""LangGraph workflow for multi-agent system"""

import asyncio
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional

from langgraph.graph import END, StateGraph

from cn_ai_hedge_fund.agents.decision_fusion.agent import DecisionFusionAgent
from cn_ai_hedge_fund.agents.fundamental.agent import FundamentalAgent
from cn_ai_hedge_fund.agents.money_flow.agent import MoneyFlowAgent
from cn_ai_hedge_fund.agents.risk.agent import RiskAgent
from cn_ai_hedge_fund.agents.technical.agent import TechnicalAgent
from cn_ai_hedge_fund.core.models import AnalysisResult, Position, RiskResult, StockQuote, TradeSignal
from cn_ai_hedge_fund.data_sources.factory import get_data_source
from cn_ai_hedge_fund.logger import logger


@dataclass
class WorkflowState:
    """Workflow state"""
    symbols: List[str] = field(default_factory=list)
    watchlist: List[str] = field(default_factory=list)
    
    market_data: Dict[str, StockQuote] = field(default_factory=dict)
    
    technical_results: Dict[str, AnalysisResult] = field(default_factory=dict)
    fundamental_results: Dict[str, AnalysisResult] = field(default_factory=dict)
    money_flow_results: Dict[str, AnalysisResult] = field(default_factory=dict)
    
    risk_results: Dict[str, RiskResult] = field(default_factory=dict)
    
    signals: List[TradeSignal] = field(default_factory=list)
    
    timestamp: datetime = field(default_factory=datetime.now)
    errors: List[str] = field(default_factory=list)


class MultiAgentWorkflow:
    """Multi-agent workflow using LangGraph"""
    
    def __init__(self):
        self.data_source = get_data_source()
        
        self.technical_agent = TechnicalAgent()
        self.fundamental_agent = FundamentalAgent()
        self.money_flow_agent = MoneyFlowAgent()
        self.risk_agent = RiskAgent()
        self.fusion_agent = DecisionFusionAgent()
        
        self.graph = self._build_graph()
    
    def _build_graph(self) -> StateGraph:
        """Build LangGraph workflow"""
        
        workflow = StateGraph(WorkflowState)
        
        workflow.add_node("collect_data", self._collect_data_node)
        workflow.add_node("parallel_analysis", self._parallel_analysis_node)
        workflow.add_node("risk_check", self._risk_check_node)
        workflow.add_node("decision_fusion", self._decision_fusion_node)
        
        workflow.set_entry_point("collect_data")
        workflow.add_edge("collect_data", "parallel_analysis")
        workflow.add_edge("parallel_analysis", "risk_check")
        workflow.add_edge("risk_check", "decision_fusion")
        workflow.add_edge("decision_fusion", END)
        
        return workflow.compile()
    
    async def _collect_data_node(self, state: WorkflowState) -> WorkflowState:
        """Collect market data"""
        
        try:
            symbols = state.watchlist or state.symbols
            
            if not symbols:
                state.errors.append("No symbols to analyze")
                return state
            
            quotes = await self.data_source.get_quotes(symbols)
            state.market_data = quotes
            
            logger.info(f"Collected data for {len(quotes)} symbols")
        
        except Exception as e:
            logger.error(f"Data collection error: {e}")
            state.errors.append(f"Data collection error: {str(e)}")
        
        return state
    
    async def _parallel_analysis_node(self, state: WorkflowState) -> WorkflowState:
        """Parallel analysis by multiple agents"""
        
        try:
            tasks = []
            symbol_list = list(state.market_data.keys())
            
            for symbol in symbol_list:
                quote = state.market_data.get(symbol)
                if not quote:
                    continue
                
                tasks.append(self.technical_agent.analyze(quote))
                tasks.append(self.fundamental_agent.analyze(quote))
                tasks.append(self.money_flow_agent.analyze(quote))
            
            results = await asyncio.gather(*tasks, return_exceptions=True)
            
            for i, symbol in enumerate(symbol_list):
                offset = i * 3
                
                if not isinstance(results[offset], Exception):
                    state.technical_results[symbol] = results[offset]
                
                if not isinstance(results[offset + 1], Exception):
                    state.fundamental_results[symbol] = results[offset + 1]
                
                if not isinstance(results[offset + 2], Exception):
                    state.money_flow_results[symbol] = results[offset + 2]
            
            logger.info(f"Analysis completed for {len(symbol_list)} symbols")
        
        except Exception as e:
            logger.error(f"Analysis error: {e}")
            state.errors.append(f"Analysis error: {str(e)}")
        
        return state
    
    async def _risk_check_node(self, state: WorkflowState) -> WorkflowState:
        """Risk check for each symbol"""
        
        try:
            positions = []
            
            for symbol in state.market_data.keys():
                quote = state.market_data.get(symbol)
                if not quote:
                    continue
                
                risk_result = await self.risk_agent.analyze(quote, positions)
                state.risk_results[symbol] = risk_result
            
            logger.info(f"Risk check completed for {len(state.risk_results)} symbols")
        
        except Exception as e:
            logger.error(f"Risk check error: {e}")
            state.errors.append(f"Risk check error: {str(e)}")
        
        return state
    
    async def _decision_fusion_node(self, state: WorkflowState) -> WorkflowState:
        """Fuse all signals into final decision"""
        
        try:
            for symbol in state.market_data.keys():
                quote = state.market_data.get(symbol)
                if not quote:
                    continue
                
                analysis_results = {
                    "technical": state.technical_results.get(symbol),
                    "fundamental": state.fundamental_results.get(symbol),
                    "money_flow": state.money_flow_results.get(symbol),
                }
                
                risk_result = state.risk_results.get(symbol)
                
                signal = self.fusion_agent.fuse(quote, analysis_results, risk_result)
                
                if signal.action != "hold":
                    state.signals.append(signal)
            
            state.signals.sort(key=lambda x: x.confidence, reverse=True)
            
            logger.info(f"Generated {len(state.signals)} signals")
        
        except Exception as e:
            logger.error(f"Decision fusion error: {e}")
            state.errors.append(f"Decision fusion error: {str(e)}")
        
        return state
    
    async def run(self, symbols: List[str], watchlist: List[str] = None) -> WorkflowState:
        """Run the workflow"""
        
        initial_state = WorkflowState(
            symbols=symbols,
            watchlist=watchlist or symbols,
        )
        
        result = await self.graph.ainvoke(initial_state)
        
        return result
    
    async def analyze_single(self, symbol: str) -> TradeSignal:
        """Analyze a single stock"""
        
        quote = await self.data_source.get_quote(symbol)
        
        if not quote:
            return TradeSignal(
                symbol=symbol,
                action="hold",
                price=0.0,
                confidence=0.0,
                reasoning="无法获取行情数据",
            )
        
        try:
            technical_result = await self.technical_agent.analyze(quote)
            fundamental_result = await self.fundamental_agent.analyze(quote)
            money_flow_result = await self.money_flow_agent.analyze(quote)
            risk_result = await self.risk_agent.analyze(quote, [])
            
            analysis_results = {
                "technical": technical_result,
                "fundamental": fundamental_result,
                "money_flow": money_flow_result,
            }
            
            signal = self.fusion_agent.fuse(quote, analysis_results, risk_result)
            
            return signal
        
        except Exception as e:
            logger.error(f"Analysis error for {symbol}: {e}")
            return TradeSignal(
                symbol=symbol,
                action="hold",
                price=quote.price,
                confidence=0.0,
                reasoning=f"分析失败: {str(e)}",
            )


async def main():
    """Test the workflow"""
    
    workflow = MultiAgentWorkflow()
    
    watchlist = ["600519", "000858", "601318"]
    
    result = await workflow.run(watchlist=watchlist)
    
    print(f"\n=== Analysis Results ===")
    print(f"Symbols analyzed: {len(result.market_data)}")
    print(f"Signals generated: {len(result.signals)}")
    
    for signal in result.signals[:5]:
        print(f"\n{signal.symbol}: {signal.action} (confidence: {signal.confidence:.2f})")
        print(f"  Reason: {signal.reasoning[:100]}")


if __name__ == "__main__":
    asyncio.run(main())
