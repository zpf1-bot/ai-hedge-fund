# 中国版 AI Hedge Fund 多 Agent 架构设计方案

## 一、系统架构总览

```
┌─────────────────────────────────────────────────────────────────────────────────────────────┐
│                                   中国版 AI Hedge Fund                                        │
├─────────────────────────────────────────────────────────────────────────────────────────────┤
│                                                                                              │
│  ┌──────────────────────────────────────────────────────────────────────────────────────┐    │
│  │                              消息总线层 (Message Bus)                                 │    │
│  │                         Redis Pub/Sub + Kafka 事件流                                  │    │
│  └──────────────────────────────────────────────────────────────────────────────────────┘    │
│                    ▲                          ▼                          ▲                  │
│  ┌─────────────────┴───────────────────────┬─────────────────────────────┴───────────────┐  │
│  │                                     Agent 编排层                                        │  │
│  │                              LangGraph Workflow Engine                                 │  │
│  │  ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐            │  │
│  │  │ 行情    │ │ 基本面  │ │ 资金    │ │ 情绪    │ │ 行业    │ │ 风险    │            │  │
│  │  │ Agent   │ │ Agent   │ │ Agent   │ │ Agent   │ │ Agent   │ │ Agent   │            │  │
│  │  └────┬────┘ └────┬────┘ └────┬────┘ └────┬────┘ └────┬────┘ └────┬────┘            │  │
│  │       │           │           │           │           │           │                  │  │
│  │  ┌────┴───────────┴───────────┴───────────┴───────────┴───────────┴────────────┐    │  │
│  │  │                          决策融合 Agent                                        │    │  │
│  │  └────────────────────────────────────────────────────────────────────────────┘    │  │
│  └─────────────────────────────────────────────────────────────────────────────────────┘  │
│                    ▲                          ▼                                            │
│  ┌─────────────────┴───────────────────────┬─────────────────────────────────────────┐    │
│  │                                     数据服务层                                        │    │
│  │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐            │    │
│  │  │  实时行情    │  │  分时/盘口   │  │  财务/研报   │  │  特色数据    │            │    │
│  │  │  (K线/Tick) │  │  (Level2)    │  │  (融资融券)  │  │  (北向/龙虎) │            │    │
│  │  └──────────────┘  └──────────────┘  └──────────────┘  └──────────────┘            │    │
│  └─────────────────────────────────────────────────────────────────────────────────────┘    │
│                    ▲                          ▼                                            │
│  ┌─────────────────┴───────────────────────┬─────────────────────────────────────────┐    │
│  │                                     数据源层                                          │    │
│  │  ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐            │    │
│  │  │ 东方财富 │ │  同花顺  │ │  雪球   │ │  港股   │ │  指数   │ │  期货   │            │    │
│  │  └─────────┘ └─────────┘ └─────────┘ └─────────┘ └─────────┘ └─────────┘            │    │
│  └─────────────────────────────────────────────────────────────────────────────────────┘    │
│                                                                                              │
│  ┌──────────────────────────────────────────────────────────────────────────────────────┐    │
│  │                              执行与风控层                                              │    │
│  │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐              │    │
│  │  │  交易执行   │  │  仓位管理    │  │  中国特色   │  │  告警监控   │              │    │
│  │  │  (券商API)  │  │  (T+1/涨跌停)│  │  (新股/ETF) │  │  (Prometheus)│              │    │
│  │  └──────────────┘  └──────────────┘  └──────────────┘  └──────────────┘              │    │
│  └──────────────────────────────────────────────────────────────────────────────────────┘    │
│                                                                                              │
└─────────────────────────────────────────────────────────────────────────────────────────────┘
```

## 二、核心 Agent 详细设计

### 2.1 Agent 职责矩阵

| Agent 名称 | 输入数据 | 输出结果 | 核心能力 |
|-----------|---------|---------|---------|
| **MarketDataAgent** | 实时行情/K线/Level2 | 价格/涨跌幅/成交量/盘口 | 技术指标计算 |
| **FundamentalAgent** | 财务报告/行业数据 | 估值/成长性/盈利能力 | 财务分析 |
| **MoneyFlowAgent** | 北向资金/融资融券/龙虎榜 | 资金流向/主力动向 | 资金分析 |
| **SentimentAgent** | 研报/新闻/社交媒体 | 情绪指标/热点追踪 | NLP情感分析 |
| **IndustryAgent** | 行业轮动/政策/景气度 | 行业趋势/相对强弱 | 行业比较 |
| **RiskAgent** | 持仓/规则库/黑天鹅 | 风险评分/风控建议 | 规则引擎 |
| **DecisionAgent** | 多Agent结果融合 | 最终交易决策 | 多模态融合 |
| **ExecutionAgent** | 交易指令/仓位 | 成交结果/持仓更新 | 订单管理 |

### 2.2 LangGraph 工作流定义

```python
# agents/workflow.py
from langgraph.graph import StateGraph, END
from langgraph.prebuilt import ToolNode
from typing import TypedDict, Annotated
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
import operator


class TradeAction(str, Enum):
    BUY = "buy"
    SELL = "sell"
    HOLD = "hold"
    WAIT = "wait"


@dataclass
class MarketState:
    """全局状态"""
    # 原始数据
    symbols: list[str] = field(default_factory=list)
    quotes: dict = field(default_factory=dict)
    fundamentals: dict = field(default_factory=dict)
    money_flows: dict = field(default_factory=dict)
    sentiments: dict = field(default_factory=dict)
    industries: dict = field(default_factory=dict)
    
    # Agent 分析结果
    technical_analysis: dict = field(default_factory=dict)
    fundamental_analysis: dict = field(default_factory=dict)
    money_flow_analysis: dict = field(default_factory=dict)
    sentiment_analysis: dict = field(default_factory=dict)
    industry_analysis: dict = field(default_factory=dict)
    risk_analysis: dict = field(default_factory=dict)
    
    # 融合决策
    final_decision: dict = field(default_factory=dict)
    trade_signals: list = field(default_factory=list)
    
    # 元数据
    timestamp: datetime = field(default_factory=datetime.now)
    error_messages: list = field(default_factory=list)


def create_trading_workflow() -> StateGraph:
    """创建交易决策工作流"""
    
    workflow = StateGraph(MarketState)
    
    # 添加节点
    workflow.add_node("fetch_market_data", fetch_market_data_node)
    workflow.add_node("fetch_fundamental", fetch_fundamental_node)
    workflow.add_node("fetch_money_flow", fetch_money_flow_node)
    workflow.add_node("fetch_sentiment", fetch_sentiment_node)
    workflow.add_node("fetch_industry", fetch_industry_node)
    
    workflow.add_node("analyze_technical", analyze_technical_node)
    workflow.add_node("analyze_fundamental", analyze_fundamental_node)
    workflow.add_node("analyze_money_flow", analyze_money_flow_node)
    workflow.add_node("analyze_sentiment", analyze_sentiment_node)
    workflow.add_node("analyze_industry", analyze_industry_node)
    
    workflow.add_node("analyze_risk", analyze_risk_node)
    workflow.add_node("fuse_decision", fuse_decision_node)
    workflow.add_node("execute_trades", execute_trades_node)
    
    # 定义边 - 数据获取阶段（并行）
    workflow.add_edge("__start__", "fetch_market_data")
    workflow.add_edge("__start__", "fetch_fundamental")
    workflow.add_edge("__start__", "fetch_money_flow")
    workflow.add_edge("__start__", "fetch_sentiment")
    workflow.add_edge("__start__", "fetch_industry")
    
    # 数据获取完成后进入分析阶段
    workflow.add_edge("fetch_market_data", "analyze_technical")
    workflow.add_edge("fetch_fundamental", "analyze_fundamental")
    workflow.add_edge("fetch_money_flow", "analyze_money_flow")
    workflow.add_edge("fetch_sentiment", "analyze_sentiment")
    workflow.add_edge("fetch_industry", "analyze_industry")
    
    # 分析阶段完成后进入风控
    workflow.add_edge("analyze_technical", "analyze_risk")
    workflow.add_edge("analyze_fundamental", "analyze_risk")
    workflow.add_edge("analyze_money_flow", "analyze_risk")
    workflow.add_edge("analyze_sentiment", "analyze_risk")
    workflow.add_edge("analyze_industry", "analyze_risk")
    
    # 风控完成后进行决策融合
    workflow.add_edge("analyze_risk", "fuse_decision")
    
    # 决策后执行交易
    workflow.add_edge("fuse_decision", "execute_trades")
    workflow.add_edge("execute_trades", END)
    
    return workflow.compile()


# ============ Node 实现 ============

async def fetch_market_data_node(state: MarketState) -> MarketState:
    """获取市场数据"""
    from data_sources import get_realtime_quotes, get_kline_data, get_level2_data
    
    quotes = await get_realtime_quotes(state.symbols)
    state.quotes = {q.symbol: q for q in quotes}
    
    # 获取分时数据用于短线分析
    for symbol in state.symbols:
        tick_data = await get_level2_data(symbol)
        state.quotes[symbol].tick_data = tick_data
    
    return state


async def fetch_fundamental_node(state: MarketState) -> MarketState:
    """获取基本面数据"""
    from data_sources import get_financial_data, get_earnings_forecast
    
    for symbol in state.symbols:
        financial = await get_financial_data(symbol)
        forecast = await get_earnings_forecast(symbol)
        state.fundamentals[symbol] = {
            "financial": financial,
            "forecast": forecast
        }
    
    return state


async def fetch_money_flow_node(state: MarketState) -> MarketState:
    """获取资金流向数据"""
    from data_sources import (
        get_north_money_flow,
        get_margin_trading,
        get_longhub_data
    )
    
    # 北向资金
    north_flow = await get_north_money_flow()
    state.money_flows["north"] = north_flow
    
    # 融资融券
    margin = await get_margin_trading()
    state.money_flows["margin"] = margin
    
    # 龙虎榜
    longhub = await get_longhub_data()
    state.money_flows["longhub"] = longhub
    
    return state


async def fetch_sentiment_node(state: MarketState) -> MarketState:
    """获取情绪数据"""
    from data_sources import (
        get_research_reports,
        get_stock_news,
        get_social_sentiment
    )
    
    for symbol in state.symbols:
        reports = await get_research_reports(symbol)
        news = await get_stock_news(symbol)
        social = await get_social_sentiment(symbol)
        
        state.sentiments[symbol] = {
            "reports": reports,
            "news": news,
            "social": social
        }
    
    return state


async def fetch_industry_node(state: MarketState) -> MarketState:
    """获取行业数据"""
    from data_sources import get_industry_trends, get_policy_news
    
    industries = await get_industry_trends()
    policies = await get_policy_news()
    
    state.industries = {
        "trends": industries,
        "policies": policies
    }
    
    return state


async def analyze_technical_node(state: MarketState) -> MarketState:
    """技术分析 Agent"""
    from agents.technical import TechnicalAgent
    
    agent = TechnicalAgent()
    
    for symbol, quote in state.quotes.items():
        kline = quote.get("kline", [])
        analysis = await agent.analyze(
            symbol=symbol,
            price=quote.price,
            kline=kline,
            volume=quote.volume,
            amount=quote.amount
        )
        state.technical_analysis[symbol] = analysis
    
    return state


async def analyze_fundamental_node(state: MarketState) -> MarketState:
    """基本面分析 Agent"""
    from agents.fundamental import FundamentalAgent
    
    agent = FundamentalAgent()
    
    for symbol, fundamentals in state.fundamentals.items():
        analysis = await agent.analyze(
            symbol=symbol,
            financial=fundamentals.get("financial"),
            forecast=fundamentals.get("forecast")
        )
        state.fundamental_analysis[symbol] = analysis
    
    return state


async def analyze_money_flow_node(state: MarketState) -> MarketState:
    """资金流向分析 Agent"""
    from agents.money_flow import MoneyFlowAgent
    
    agent = MoneyFlowAgent()
    
    # 综合分析各类资金流向
    analysis = await agent.analyze(
        north_flow=state.money_flows.get("north"),
        margin=state.money_flows.get("margin"),
        longhub=state.money_flows.get("longhub"),
        quotes=state.quotes
    )
    state.money_flow_analysis = analysis
    
    return state


async def analyze_sentiment_node(state: MarketState) -> MarketState:
    """情绪分析 Agent"""
    from agents.sentiment import SentimentAgent
    
    agent = SentimentAgent()
    
    for symbol, sentiment in state.sentiments.items():
        analysis = await agent.analyze(
            symbol=symbol,
            reports=sentiment.get("reports", []),
            news=sentiment.get("news", []),
            social=sentiment.get("social")
        )
        state.sentiment_analysis[symbol] = analysis
    
    return state


async def analyze_industry_node(state: MarketState) -> MarketState:
    """行业分析 Agent"""
    from agents.industry import IndustryAgent
    
    agent = IndustryAgent()
    
    for symbol in state.symbols:
        # 获取股票所属行业
        industry = get_stock_industry(symbol)
        analysis = await agent.analyze(
            symbol=symbol,
            industry=industry,
            industry_trends=state.industries.get("trends"),
            policies=state.industries.get("policies")
        )
        state.industry_analysis[symbol] = analysis
    
    return state


async def analyze_risk_node(state: MarketState) -> MarketState:
    """风险分析 Agent"""
    from agents.risk import RiskAgent
    
    agent = RiskAgent()
    
    # 基于所有分析结果进行风控检查
    risk_analysis = await agent.analyze(
        technical=state.technical_analysis,
        fundamental=state.fundamental_analysis,
        money_flow=state.money_flow_analysis,
        sentiment=state.sentiment_analysis,
        industry=state.industry_analysis,
        current_positions=get_current_positions()
    )
    state.risk_analysis = risk_analysis
    
    return state


async def fuse_decision_node(state: MarketState) -> MarketState:
    """决策融合 Agent"""
    from agents.decision import DecisionFusionAgent
    
    agent = DecisionFusionAgent()
    
    # 融合所有分析结果
    decision = await agent.fuse(
        technical=state.technical_analysis,
        fundamental=state.fundamental_analysis,
        money_flow=state.money_flow_analysis,
        sentiment=state.sentiment_analysis,
        industry=state.industry_analysis,
        risk=state.risk_analysis
    )
    state.final_decision = decision
    
    # 生成交易信号
    signals = agent.generate_signals(
        decision=decision,
        quotes=state.quotes
    )
    state.trade_signals = signals
    
    return state


async def execute_trades_node(state: MarketState) -> MarketState:
    """交易执行 Agent"""
    from agents.execution import ExecutionAgent
    
    agent = ExecutionAgent()
    
    # 执行交易信号
    results = await agent.execute(
        signals=state.trade_signals,
        positions=get_current_positions()
    )
    
    state.execution_results = results
    
    return state
```

### 2.3 各 Agent 详细实现

```python
# agents/technical.py
"""
技术分析 Agent - 支持中国股市特色指标
"""
from dataclasses import dataclass
from typing import Optional
import numpy as np


@dataclass
class TechnicalSignal:
    symbol: str
    recommendation: str  # strong_buy/buy/hold/sell/strong_sell
    confidence: float
    indicators: dict
    pattern: Optional[str] = None
    support: float = None
    resistance: float = None


class TechnicalAgent:
    """技术分析 Agent"""
    
    def __init__(self):
        self.llm = get_llm_client()
    
    async def analyze(self, symbol: str, price: float, kline: list, 
                      volume: int, amount: float) -> TechnicalSignal:
        # 计算技术指标
        indicators = self._calculate_indicators(kline)
        
        # 识别技术形态
        pattern = self._identify_pattern(kline)
        
        # 计算支撑阻力
        support, resistance = self._calc_support_resistance(kline)
        
        # 生成信号
        recommendation, confidence = self._generate_signal(
            indicators, pattern
        )
        
        # LLM 二次确认（可选）
        llm_analysis = await self._llm_analysis(
            symbol, price, indicators, pattern
        )
        
        return TechnicalSignal(
            symbol=symbol,
            recommendation=recommendation,
            confidence=confidence,
            indicators=indicators,
            pattern=pattern,
            support=support,
            resistance=resistance
        )
    
    def _calculate_indicators(self, kline: list) -> dict:
        """计算技术指标"""
        closes = [k['close'] for k in kline]
        volumes = [k['volume'] for k in kline]
        
        # 移动平均
        ma5 = np.mean(closes[-5:])
        ma10 = np.mean(closes[-10:])
        ma20 = np.mean(closes[-20:])
        ma60 = np.mean(closes[-60:])
        
        # MACD
        ema12 = self._ema(closes, 12)
        ema26 = self._ema(closes, 26)
        dif = ema12 - ema26
        dea = self._ema(dif, 9)
        macd = 2 * (dif - dea)
        
        # KDJ
        k, d, j = self._kdj(kline)
        
        # RSI
        rsi6 = self._rsi(closes, 6)
        rsi12 = self._rsi(closes, 12)
        
        # 布林带
        bb_upper, bb_middle, bb_lower = self._bollinger(closes)
        
        # 成交量指标
        vol_ma5 = np.mean(volumes[-5:])
        vol_ratio = volumes[-1] / vol_ma5 if vol_ma5 > 0 else 1
        
        # A股特色：涨停基因
        limit_up_count = self._count_limit_up(kline[-20:])
        
        return {
            "ma5": ma5, "ma10": ma10, "ma20": ma20, "ma60": ma60,
            "macd": macd, "dif": dif, "dea": dea,
            "k": k, "d": d, "j": j,
            "rsi6": rsi6, "rsi12": rsi12,
            "bb_upper": bb_upper, "bb_middle": bb_middle, "bb_lower": bb_lower,
            "vol_ratio": vol_ratio,
            "limit_up_count": limit_up_count
        }
    
    def _generate_signal(self, indicators: dict, pattern: str) -> tuple:
        """生成技术信号"""
        score = 0
        
        # 均线多头排列
        if indicators["ma5"] > indicators["ma10"] > indicators["ma20"]:
            score += 2
        
        # MACD 金叉
        if indicators["dif"] > indicators["dea"] and indicators["macd"] > 0:
            score += 2
        
        # KDJ 超卖金叉
        if indicators["k"] < 20 and indicators["k"] > indicators["d"]:
            score += 1
        
        # RSI 超卖
        if indicators["rsi6"] < 30:
            score += 1
        
        # 布林下轨支撑
        if indicators["bb_lower"] > 0:
            score += 1
        
        # 涨停基因
        if indicators["limit_up_count"] >= 3:
            score += 2
        
        # 形态加成
        if pattern in ["突破", "启涨", "回踩"]:
            score += 2
        
        # 转换为信号
        if score >= 7:
            return "strong_buy", 0.9
        elif score >= 4:
            return "buy", 0.7
        elif score >= 0:
            return "hold", 0.5
        else:
            return "sell", 0.6
    
    def _llm_analysis(self, symbol: str, price: float, 
                     indicators: dict, pattern: str) -> str:
        """LLM 辅助分析"""
        prompt = f"""
        请分析股票 {symbol} 当前价格 {price} 的技术面：
        
        技术指标：
        - MA5: {indicators['ma5']:.2f}, MA10: {indicators['ma10']:.2f}, MA20: {indicators['ma20']:.2f}
        - MACD: {indicators['macd']:.2f}, DIF: {indicators['dif']:.2f}, DEA: {indicators['dea']:.2f}
        - K: {indicators['k']:.2f}, D: {indicators['d']:.2f}, J: {indicators['j']:.2f}
        - RSI6: {indicators['rsi6']:.2f}, RSI12: {indicators['rsi12']:.2f}
        
        形态识别：{pattern}
        
        请给出简短的技术面分析结论。
        """
        # 调用 LLM...
        return ""
```

```python
# agents/money_flow.py
"""
资金流向分析 Agent - 中国股市特色
"""
from dataclasses import dataclass
from typing import List, Dict
from datetime import datetime, timedelta


@dataclass
class MoneyFlowSignal:
    north_money_score: float      # 北向资金评分
    margin_score: float           # 融资融券评分
    longhub_score: float          # 龙虎榜评分
    main_force_score: float       # 主力资金评分
    overall_score: float          # 综合评分
    recommendation: str
    key_insights: List[str]


class MoneyFlowAgent:
    """资金流向分析 Agent"""
    
    def __init__(self):
        self.llm = get_llm_client()
    
    async def analyze(self, north_flow: dict, margin: dict, 
                      longhub: list, quotes: dict) -> MoneyFlowSignal:
        # 分析北向资金
        north_score, north_insights = self._analyze_north_money(north_flow)
        
        # 分析融资融券
        margin_score, margin_insights = self._analyze_margin(margin)
        
        # 分析龙虎榜
        longhub_score, longhub_insights = self._analyze_longhub(longhub)
        
        # 分析主力资金
        main_force_score, main_force_insights = self._analyze_main_force(
            quotes, longhub
        )
        
        # 综合评分
        overall = (north_score * 0.3 + 
                  margin_score * 0.25 + 
                  longhub_score * 0.2 + 
                  main_force_score * 0.25)
        
        recommendation = self._get_recommendation(overall)
        
        all_insights = north_insights + margin_insights + \
                      longhub_insights + main_force_insights
        
        return MoneyFlowSignal(
            north_money_score=north_score,
            margin_score=margin_score,
            longhub_score=longhub_score,
            main_force_score=main_force_score,
            overall_score=overall,
            recommendation=recommendation,
            key_insights=all_insights
        )
    
    def _analyze_north_money(self, north_flow: dict) -> tuple:
        """分析北向资金"""
        insights = []
        score = 0
        
        if not north_flow:
            return 0.5, ["北向资金数据不可用"]
        
        net_inflow = north_flow.get("net_inflow", 0)
        trend = north_flow.get("trend", "neutral")  # increasing/decreasing/neutral
        
        # 净流入为正
        if net_inflow > 0:
            score += 2
            insights.append(f"北向资金净流入 {net_inflow/100:.2f}亿")
        
        # 连续流入
        if trend == "increasing":
            score += 3
            insights.append("北向资金连续净流入")
        
        # 持股变动
        holdings_change = north_flow.get("top_holdings_change", [])
        if holdings_change:
            increase_count = sum(1 for h in holdings_change if h["change"] > 0)
            if increase_count >= 5:
                score += 2
                insights.append(f"重仓股中 {increase_count} 只获增持")
        
        return min(score / 7, 1.0), insights
    
    def _analyze_margin(self, margin: dict) -> tuple:
        """分析融资融券"""
        insights = []
        score = 0
        
        if not margin:
            return 0.5, ["融资融券数据不可用"]
        
        margin_balance = margin.get("balance", 0)
        margin_change = margin.get("change_pct", 0)
        
        # 融资余额增长
        if margin_change > 3:
            score += 2
            insights.append(f融资余额较昨日增长 {margin_change:.1f}%")
        
        # 融资买入占比
        fin_buy_ratio = margin.get("fin_buy_ratio", 0)
        if fin_buy_ratio > 0.3:
            score += 2
            insights.append(f"融资买入占比 {fin_buy_ratio*100:.1f}% 较高")
        
        # 融资集中度
        top_financed = margin.get("top_stocks", [])
        if top_financed:
            score += 1
        
        return min(score / 5, 1.0), insights
    
    def _analyze_longhub(self, longhub: list) -> tuple:
        """分析龙虎榜"""
        insights = []
        score = 0
        
        if not longhub:
            return 0.5, ["今日无龙虎榜数据"]
        
        # 机构净买入
        net_buy_total = sum(h.get("net_amount", 0) for h in longhub)
        if net_buy_total > 0:
            score += 2
            insights.append(f"龙虎榜机构净买入 {net_buy_total/10000:.2f}万")
        
        # 知名游资
        famous_funds = ["中信证券", "华泰证券", "国泰君安", "东方财富"]
        for item in longhub:
            seats = item.get("buy_seats", [])
            for seat in seats:
                if any(fund in seat for fund in famous_funds):
                    score += 1
                    insights.append(f"知名游资买入: {seat}")
                    break
        
        return min(score / 5, 1.0), insights
    
    def _analyze_main_force(self, quotes: dict, longhub: list) -> tuple:
        """分析主力资金"""
        insights = []
        score = 0
        
        # 统计大单净流入
        large_net_inflow = 0
        for symbol, quote in quotes.items():
            large_inflow = quote.get("large_order_net", 0)
            large_net_inflow += large_inflow
            
            if large_inflow > 10000:  # 千万级别
                score += 1
        
        if large_net_inflow > 0:
            score += 2
            insights.append(f"主力资金净流入 {large_net_inflow/10000:.2f}万")
        
        return min(score / 5, 1.0), insights
    
    def _get_recommendation(self, score: float) -> str:
        if score >= 0.8:
            return "strong_buy"
        elif score >= 0.6:
            return "buy"
        elif score >= 0.4:
            return "hold"
        else:
            return "sell"
```

```python
# agents/risk.py
"""
风险控制 Agent - 中国股市特色规则
"""
from dataclasses import dataclass
from typing import List, Dict, Optional
from datetime import datetime, timedelta
from enum import Enum


class RiskLevel(Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    EXTREME = "extreme"


@dataclass
class RiskCheckResult:
    passed: bool
    risk_level: RiskLevel
    risk_score: float  # 0-100
    violations: List[str]
    warnings: List[str]
    suggestions: List[str]


@dataclass
class Position:
    symbol: str
    quantity: int
    cost: float
    buy_date: datetime


class RiskAgent:
    """风险控制 Agent"""
    
    # 中国股市特色规则
    LIMIT_UP_NORMAL = 0.10      # 普通股 10%
    LIMIT_UP_ST = 0.05          # ST股 5%
    LIMIT_UP_NEW = 0.20        # 新股上市首日 20% (科创板/创业板)
    
    T1_SETTLEMENT = True        # T+1 结算
    MIN_TRADE_AMOUNT = 100      # 最小交易金额 100元
    
    def __init__(self, config: dict = None):
        self.config = config or {}
        self.max_position_pct = self.config.get("max_position_pct", 0.20)
        self.max_st_pct = self.config.get("max_st_pct", 0.05)
        self.max_new_stock_days = self.config.get("max_new_stock_days", 60)
        self.stop_loss_pct = self.config.get("stop_loss_pct", 0.07)
        self.max_drawdown = self.config.get("max_drawdown", 0.15)
    
    async def analyze(self, technical: dict, fundamental: dict,
                      money_flow: dict, sentiment: dict, 
                      industry: dict, current_positions: List[Position]
                      ) -> Dict[str, RiskCheckResult]:
        results = {}
        
        # 对每个关注的股票进行风控检查
        for symbol in technical.keys():
            quote = self._get_quote(symbol)
            analysis = self._merge_analysis(
                technical.get(symbol, {}),
                fundamental.get(symbol, {}),
                money_flow.get(symbol, {}),
                sentiment.get(symbol, {}),
                industry.get(symbol, {})
            )
            
            # 风控检查
            result = self._check_risk(
                symbol=symbol,
                quote=quote,
                analysis=analysis,
                current_positions=current_positions
            )
            results[symbol] = result
        
        return results
    
    def _check_risk(self, symbol: str, quote: dict, analysis: dict,
                   current_positions: List[Position]) -> RiskCheckResult:
        """执行风控检查"""
        violations = []
        warnings = []
        suggestions = []
        risk_score = 0
        
        # 1. 涨跌停检查
        if quote.get("limit_up"):
            violations.append(f"{symbol} 已涨停，无法买入")
            risk_score += 30
        
        if quote.get("limit_down"):
            violations.append(f"{symbol} 已跌停，无法卖出")
            risk_score += 30
        
        # 2. ST股票检查
        if quote.get("is_st"):
            violations.append("ST股票禁止买入")
            risk_score += 40
        
        # 3. 新股检查
        listing_date = quote.get("listing_date")
        if listing_date:
            days_since_listing = (datetime.now() - listing_date).days
            if days_since_listing < self.max_new_stock_days:
                warnings.append(f"新股上市不足{self.max_new_stock_days}天")
                risk_score += 20
        
        # 4. 持仓集中度检查
        for pos in current_positions:
            if pos.symbol == symbol:
                position_pct = (pos.quantity * quote.get("price", 0)) / \
                              self._get_total_capital()
                if position_pct >= self.max_position_pct:
                    violations.append(
                        f"持仓已超 {self.max_position_pct*100}%"
                    )
                    risk_score += 25
        
        # 5. T+1 检查
        for pos in current_positions:
            if pos.symbol == symbol:
                if self._is_t1_restricted(pos):
                    violations.append("T+1 限制，当日不能卖出")
                    risk_score += 20
        
        # 6. 止损检查
        for pos in current_positions:
            if pos.symbol == symbol:
                current_price = quote.get("price", 0)
                if current_price > 0:
                    loss_pct = (pos.cost - current_price) / pos.cost
                    if loss_pct >= self.stop_loss_pct:
                        warnings.append(
                            f"触发止损线 {self.stop_loss_pct*100}%"
                        )
                        suggestions.append("建议止损")
                        risk_score += 30
        
        # 7. 最大回撤检查
        if self._check_max_drawdown():
            violations.append("组合最大回撤超限")
            risk_score += 50
        
        # 8. 资金使用率检查
        cash_ratio = self._get_cash_ratio()
        if cash_ratio < 0.1:
            warnings.append("可用资金不足10%")
            suggestions.append("建议保留充足现金")
        
        # 9. 市场风险检查
        market_risk = self._check_market_risk()
        if market_risk:
            warnings.append("市场整体风险较高")
            risk_score += 15
        
        # 10. 行业风险检查
        industry_risk = self._check_industry_risk(symbol, industry)
        if industry_risk:
            warnings.append(industry_risk)
            risk_score += 10
        
        # 计算风险等级
        if risk_score >= 70:
            risk_level = RiskLevel.EXTREME
            passed = False
        elif risk_score >= 40:
            risk_level = RiskLevel.HIGH
            passed = False
        elif risk_score >= 20:
            risk_level = RiskLevel.MEDIUM
            passed = True
        else:
            risk_level = RiskLevel.LOW
            passed = True
        
        return RiskCheckResult(
            passed=passed,
            risk_level=risk_level,
            risk_score=min(risk_score, 100),
            violations=violations,
            warnings=warnings,
            suggestions=suggestions
        )
    
    def _is_t1_restricted(self, position: Position) -> bool:
        """T+1 限制检查"""
        # 当日买入的股票不能卖出
        buy_date = position.buy_date
        today = datetime.now().date()
        return buy_date.date() == today
    
    def _check_market_risk(self) -> bool:
        """市场整体风险检查"""
        # 检查市场是否处于高风险状态
        # 例如：大部分股票跌停、股灾模式等
        # 这里简化处理
        return False
    
    def _check_industry_risk(self, symbol: str, industry_data: dict) -> str:
        """行业风险检查"""
        # 检查行业是否处于下行周期
        # 政策风险等
        return None
```

### 2.4 决策融合 Agent

```python
# agents/decision.py
"""
决策融合 Agent - 多源信息融合
"""
from dataclasses import dataclass
from typing import List, Dict
import numpy as np


@dataclass
class TradeSignal:
    symbol: str
    action: str           # buy/sell/hold
    price: float          # 建议价格
    quantity: int         # 建议数量
    confidence: float     # 置信度
    reason: str           # 决策理由
    weight_factors: dict  # 各因子权重


class DecisionFusionAgent:
    """决策融合 Agent"""
    
    # 各 Agent 权重配置
    WEIGHTS = {
        "technical": 0.25,
        "fundamental": 0.25,
        "money_flow": 0.20,
        "sentiment": 0.15,
        "industry": 0.15
    }
    
    # 信号映射
    SIGNAL_MAP = {
        "strong_buy": 1.0,
        "buy": 0.7,
        "hold": 0.0,
        "sell": -0.7,
        "strong_sell": -1.0
    }
    
    def __init__(self, weights: dict = None):
        self.weights = weights or self.WEIGHTS
        self.llm = get_llm_client()
    
    async def fuse(self, technical: dict, fundamental: dict,
                   money_flow: dict, sentiment: dict,
                   industry: dict, risk: dict) -> Dict:
        """融合各 Agent 分析结果"""
        
        # 1. 转换信号为数值
        signals = {}
        for symbol in set(technical.keys()) | set(fundamental.keys()):
            signal_scores = {}
            
            # 技术面
            tech = technical.get(symbol, {})
            signal_scores["technical"] = self.SIGNAL_MAP.get(
                tech.get("recommendation", "hold"), 0
            )
            
            # 基本面
            fund = fundamental.get(symbol, {})
            signal_scores["fundamental"] = self.SIGNAL_MAP.get(
                fund.get("recommendation", "hold"), 0
            )
            
            # 资金面
            money = money_flow.get(symbol, {})
            signal_scores["money_flow"] = self.SIGNAL_MAP.get(
                money.get("recommendation", "hold"), 0
            )
            
            # 情绪面
            sent = sentiment.get(symbol, {})
            signal_scores["sentiment"] = self.SIGNAL_MAP.get(
                sent.get("recommendation", "hold"), 0
            )
            
            # 行业面
            ind = industry.get(symbol, {})
            signal_scores["industry"] = self.SIGNAL_MAP.get(
                ind.get("recommendation", "hold"), 0
            )
            
            signals[symbol] = signal_scores
        
        # 2. 加权融合
        fused_scores = {}
        for symbol, scores in signals.items():
            total_score = 0
            for factor, score in scores.items():
                weight = self.weights.get(factor, 0)
                total_score += score * weight
            
            # 3. 风控调整
            risk_result = risk.get(symbol, {})
            if not risk_result.get("passed", True):
                # 风控不通过，大幅降低分数
                total_score *= 0.3
            
            # 4. 添加量化因子增强
            quantitative_score = self._add_quantitative_boost(
                technical.get(symbol, {}),
                money_flow.get(symbol, {}),
                fundamental.get(symbol, {})
            )
            total_score += quantitative_score * 0.1
            
            fused_scores[symbol] = total_score
        
        # 5. 生成决策
        decisions = {}
        for symbol, score in fused_scores.items():
            action = self._score_to_action(score)
            decisions[symbol] = {
                "score": score,
                "action": action,
                "confidence": abs(score),
                "reason": self._generate_reason(
                    signals.get(symbol, {}),
                    risk.get(symbol, {})
                )
            }
        
        return decisions
    
    def _add_quantitative_boost(self, technical: dict, 
                                money_flow: dict, 
                                fundamental: dict) -> float:
        """量化因子增强"""
        boost = 0
        
        # 技术面量化因子
        indicators = technical.get("indicators", {})
        if indicators.get("rsi6", 50) < 25:  # RSI超卖
            boost += 0.1
        if indicators.get("macd", 0) > 0:   # MACD多头
            boost += 0.1
        if indicators.get("vol_ratio", 1) > 2:  # 成交量放大
            boost += 0.1
        
        # 资金面量化因子
        if money_flow.get("north_money_score", 0) > 0.7:
            boost += 0.1
        if money_flow.get("margin_score", 0) > 0.7:
            boost += 0.1
        
        # 基本面量化因子
        fund = fundamental.get("metrics", {})
        if fund.get("pe") and 0 < fund.get("pe", 100) < 20:
            boost += 0.1  # 低估值
        
        return boost
    
    def _score_to_action(self, score: float) -> str:
        if score >= 0.6:
            return "strong_buy"
        elif score >= 0.3:
            return "buy"
        elif score >= -0.3:
            return "hold"
        elif score >= -0.6:
            return "sell"
        else:
            return "strong_sell"
    
    def _generate_reason(self, signals: dict, risk: dict) -> str:
        """生成决策理由"""
        reasons = []
        
        # 各维度支持理由
        if signals.get("technical", 0) > 0.5:
            reasons.append("技术面多头")
        if signals.get("fundamental", 0) > 0.5:
            reasons.append("基本面良好")
        if signals.get("money_flow", 0) > 0.5:
            reasons.append("资金面流入")
        
        # 风控警告
        warnings = risk.get("warnings", [])
        if warnings:
            reasons.append(f"注意: {', '.join(warnings[:2])}")
        
        return "; ".join(reasons) if reasons else "中性观望"
    
    def generate_signals(self, decision: dict, quotes: dict) -> List[TradeSignal]:
        """生成交易信号"""
        signals = []
        
        for symbol, dec in decision.items():
            if dec["action"] in ["strong_buy", "buy"]:
                quote = quotes.get(symbol, {})
                price = quote.get("price", 0)
                
                # 计算仓位
                quantity = self._calc_position_size(
                    price=price,
                    confidence=dec["confidence"]
                )
                
                signals.append(TradeSignal(
                    symbol=symbol,
                    action="buy",
                    price=price,
                    quantity=quantity,
                    confidence=dec["confidence"],
                    reason=dec["reason"],
                    weight_factors={}
                ))
            
            elif dec["action"] in ["sell", "strong_sell"]:
                signals.append(TradeSignal(
                    symbol=symbol,
                    action="sell",
                    price=quotes.get(symbol, {}).get("price", 0),
                    quantity=self._get_holding_quantity(symbol),
                    confidence=dec["confidence"],
                    reason=dec["reason"],
                    weight_factors={}
                ))
        
        return signals
    
    def _calc_position_size(self, price: float, confidence: float) -> int:
        """计算仓位"""
        # 简化：按置信度计算仓位
        base_shares = 100
        shares = int(base_shares * confidence / price / 100) * 100
        return max(shares, 100)
    
    def _get_holding_quantity(self, symbol: str) -> int:
        """获取持仓数量"""
        # 从持仓数据获取
        return 0
```

## 三、数据流与消息传递机制

### 3.1 消息总线设计

```python
# messaging/message_bus.py
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Callable
from datetime import datetime
from enum import Enum
import asyncio
import json
import redis
from kafka import KafkaProducer, KafkaConsumer


class MessageType(Enum):
    # 数据消息
    QUOTE_UPDATE = "quote_update"
    KLINE_UPDATE = "kline_update"
    NEWS_UPDATE = "news_update"
    
    # 分析消息
    ANALYSIS_REQUEST = "analysis_request"
    ANALYSIS_RESULT = "analysis_result"
    
    # 交易消息
    TRADE_SIGNAL = "trade_signal"
    ORDER_REQUEST = "order_request"
    ORDER_RESULT = "order_result"
    
    # 系统消息
    HEARTBEAT = "heartbeat"
    ERROR = "error"


@dataclass
class Message:
    id: str
    type: MessageType
    payload: Dict[str, Any]
    timestamp: datetime
    source: str
    target: Optional[str] = None
    correlation_id: Optional[str] = None


class MessageBus:
    """消息总线"""
    
    def __init__(self, config: dict):
        self.config = config
        self.redis_client = redis.Redis(
            host=config.get("redis_host", "localhost"),
            port=config.get("redis_port", 6379),
            db=config.get("redis_db", 0)
        )
        self.kafka_producer = KafkaProducer(
            bootstrap_servers=config.get("kafka_servers", "localhost:9092"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )
        self.subscribers: Dict[MessageType, List[Callable]] = {}
        self.message_queue = asyncio.Queue()
    
    async def publish(self, message: Message):
        """发布消息"""
        # Redis Pub/Sub 用于实时消息
        channel = f"messages:{message.type.value}"
        self.redis_client.publish(
            channel,
            json.dumps({
                "id": message.id,
                "type": message.type.value,
                "payload": message.payload,
                "timestamp": message.timestamp.isoformat(),
                "source": message.source
            })
        )
        
        # Kafka 用于消息持久化
        self.kafka_producer.send(
            message.type.value,
            value=message.payload
        )
    
    async def subscribe(self, message_type: MessageType, 
                       handler: Callable):
        """订阅消息"""
        if message_type not in self.subscribers:
            self.subscribers[message_type] = []
        self.subscribers[message_type].append(handler)
        
        # 监听 Redis 频道
        pubsub = self.redis_client.pubsub()
        await pubsub.subscribe(f"messages:{message_type.value}")
        
        # 异步消费消息
        asyncio.create_task(self._consume_messages(pubsub, message_type))
    
    async def _consume_messages(self, pubsub, message_type: MessageType):
        """消费消息"""
        for message in pubsub.listen():
            if message["type"] == "message":
                data = json.loads(message["data"])
                # 触发 handlers
                for handler in self.subscribers.get(message_type, []):
                    await handler(data)


class MessageRouter:
    """消息路由器"""
    
    def __init__(self, message_bus: MessageBus):
        self.bus = message_bus
        self.routes: Dict[str, str] = {}  # topic -> agent
    
    def register_route(self, topic: str, agent_name: str):
        """注册路由"""
        self.routes[topic] = agent_name
    
    async def route(self, message: Message):
        """路由消息"""
        target = self.routes.get(message.type.value)
        if target:
            await self.bus.publish(Message(
                id=f"{message.id}_reply",
                type=MessageType.ANALYSIS_RESULT,
                payload=message.payload,
                timestamp=datetime.now(),
                source="router",
                target=target,
                correlation_id=message.id
            ))
```

### 3.2 数据缓存层

```python
# caching/data_cache.py
from dataclasses import dataclass
from typing import Any, Optional, Dict, List
from datetime import datetime, timedelta
import redis
import json
from functools import wraps


@dataclass
class CacheConfig:
    host: str = "localhost"
    port: int = 6379
    db: int = 1
    ttl: int = 300  # 默认5分钟


class DataCache:
    """数据缓存层"""
    
    def __init__(self, config: CacheConfig):
        self.redis = redis.Redis(
            host=config.host,
            port=config.port,
            db=config.db,
            decode_responses=True
        )
        self.ttl = config.ttl
    
    def _make_key(self, prefix: str, *args) -> str:
        """生成缓存键"""
        return f"{prefix}:{':'.join(str(a) for a in args)}"
    
    def get(self, key: str) -> Optional[Any]:
        """获取缓存"""
        data = self.redis.get(key)
        if data:
            return json.loads(data)
        return None
    
    def set(self, key: str, value: Any, ttl: int = None):
        """设置缓存"""
        ttl = ttl or self.ttl
        self.redis.setex(
            key,
            ttl,
            json.dumps(value)
        )
    
    def delete(self, key: str):
        """删除缓存"""
        self.redis.delete(key)
    
    def invalidate_pattern(self, pattern: str):
        """批量删除"""
        keys = self.redis.keys(pattern)
        if keys:
            self.redis.delete(*keys)


def cached(prefix: str, ttl: int = None):
    """缓存装饰器"""
    def decorator(func):
        @wraps(func)
        async def wrapper(*args, **kwargs):
            # 从缓存获取
            cache = kwargs.get("_cache")
            if cache:
                key = cache._make_key(prefix, *args[:len(args)//2])
                result = cache.get(key)
                if result is not None:
                    return result
            
            # 执行函数
            result = await func(*args, **kwargs)
            
            # 写入缓存
            if cache:
                key = cache._make_key(prefix, *args[:len(args)//2])
                cache.set(key, result, ttl)
            
            return result
        return wrapper
    return decorator


class CacheManager:
    """缓存管理器"""
    
    # 缓存策略配置
    CACHE_POLICIES = {
        # 实时行情 - 5秒
        "quote": {"ttl": 5, "prefix": "quote"},
        
        # K线数据 - 1分钟
        "kline": {"ttl": 60, "prefix": "kline"},
        
        # 分时数据 - 30秒
        "tick": {"ttl": 30, "prefix": "tick"},
        
        # 财务数据 - 1小时
        "financial": {"ttl": 3600, "prefix": "financial"},
        
        # 资金流向 - 1分钟
        "money_flow": {"ttl": 60, "prefix": "money_flow"},
        
        # 资讯新闻 - 5分钟
        "news": {"ttl": 300, "prefix": "news"},
        
        # 研报 - 1小时
        "report": {"ttl": 3600, "prefix": "report"},
        
        # 龙虎榜 - 收盘后更新
        "longhub": {"ttl": 86400, "prefix": "longhub"},
        
        # 北向资金 - 1分钟
        "north_money": {"ttl": 60, "prefix": "north_money"},
    }
    
    def __init__(self, cache: DataCache):
        self.cache = cache
    
    def invalidate_stock_cache(self, symbol: str):
        """清除股票相关缓存"""
        patterns = [
            f"quote:{symbol}:*",
            f"kline:{symbol}:*",
            f"financial:{symbol}:*",
            f"money_flow:{symbol}:*",
            f"news:{symbol}:*",
        ]
        for pattern in patterns:
            self.cache.invalidate_pattern(pattern)
    
    def invalidate_market_cache(self):
        """清除市场相关缓存"""
        patterns = [
            "north_money:*",
            "longhub:*",
            "market_index:*",
        ]
        for pattern in patterns:
            self.cache.invalidate_pattern(pattern)
```

### 3.3 数据源接入

```python
# data_sources/real_time.py
"""
实时数据源 - 东方财富/同花顺
"""
import aiohttp
import asyncio
from typing import List, Dict, Optional
from dataclasses import dataclass
from datetime import datetime
import json


@dataclass
class RealtimeQuote:
    symbol: str
    name: str
    price: float
    change: float
    change_pct: float
    volume: int
    amount: float
    open: float
    high: float
    low: float
    prev_close: float
    bid: List[float]    # 买盘
    ask: List[float]    # 卖盘
    bid_vol: List[int]  # 买量
    ask_vol: List[int]  # 卖量
    limit_up: bool
    limit_down: bool
    is_st: bool
    turnover_rate: float
    timestamp: datetime


class EastMoneyDataSource:
    """东方财富数据源"""
    
    BASE_URL = "https://push2.eastmoney.com"
    
    # 股票行情接口
    QUOTE_URL = "/api/qt/stock/get"
    
    # 板块资金流
    SECTOR_FLOW_URL = "/api/qt/ulist/nc/get"
    
    # 北向资金
    NORTH_MONEY_URL = "/api/qt/ulist/nc/get"
    
    def __init__(self):
        self.session = aiohttp.ClientSession()
    
    async def get_realtime_quote(self, symbol: str) -> Optional[RealtimeQuote]:
        """获取实时行情"""
        # A股代码转换
        secid = self._convert_symbol(symbol)
        
        url = f"{self.BASE_URL}{self.QUOTE_URL}"
        params = {
            "secid": secid,
            "fields": "f43,f44,f45,f46,f47,f48,f50,f51,f52,f55,f57,f58,f59,f60",
            "ut": "7eea3edcaed73408a5c39867bacd7abb",
            "fltt": 2,
            "invt": 2
        }
        
        async with self.session.get(url, params=params) as resp:
            data = await resp.json()
            return self._parse_quote(symbol, data)
    
    async def get_realtime_quotes(self, symbols: List[str]) -> List[RealtimeQuote]:
        """批量获取实时行情"""
        # 批量接口
        secids = [self._convert_symbol(s) for s in symbols]
        
        url = f"{self.BASE_URL}/api/qt/ulist/nc/get"
        params = {
            "fltt": 2,
            "invt": 2,
            "fields": "f43,f44,f45,f46,f47,f48,f50,f51,f52,f55,f57,f58,f59,f60",
            "secids": ",".join(secids),
            "ut": "7eea3edcaed73408a5c39867bacd7abb"
        }
        
        async with self.session.get(url, params=params) as resp:
            data = await resp.json()
            return self._parse_quotes(symbols, data)
    
    async def get_kline(self, symbol: str, 
                       period: str = "daily",
                       count: int = 100) -> List[Dict]:
        """获取K线数据"""
        secid = self._convert_symbol(symbol)
        
        url = f"{self.BASE_URL}/api/qt/stock/kline/get"
        params = {
            "secid": secid,
            "fields1": "f1,f2,f3,f4,f5,f6",
            "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
            "klt": 101 if period == "daily" else 102,
            "fqt": 0,
            "end": "20500101",
            "lmt": count
        }
        
        async with self.session.get(url, params=params) as resp:
            data = await resp.json()
            return self._parse_kline(data)
    
    async def get_level2(self, symbol: str) -> Dict:
        """获取Level2行情（盘口）"""
        secid = self._convert_symbol(symbol)
        
        url = f"{self.BASE_URL}/api/qt/stock/get"
        params = {
            "secid": secid,
            "fields": "f43,f44,f45,f46,f47,f48,f50,f51,f52,f55,f57,f58,f59,f60,f116,f117,f118,f119,f120,f121,f122,f124,f128,f136,f137,f138,f139,f140,f141",
            "ut": "7eea3edcaed73408a5c39867bacd7abb",
            "fltt": 2,
            "invt": 2
        }
        
        async with self.session.get(url, params=params) as resp:
            data = await resp.json()
            return self._parse_level2(data)
    
    async def get_north_money_flow(self) -> Dict:
        """获取北向资金流向"""
        url = f"{self.BASE_URL}{self.NORTH_MONEY_URL}"
        params = {
            "fltt": 2,
            "fields": "f1,f2,f3,f4,f12,f13,f14",
            "secids": "1.000001,1.000300",  # 上证指数、沪深300
            "ut": "7eea3edcaed73408a5c39867bacd7abb",
            "pn": 1,
            "pz": 50,
            "fs": "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23"  # 北向持股
        }
        
        async with self.session.get(url, params=params) as resp:
            data = await resp.json()
            return self._parse_north_money(data)
    
    async def get_margin_trading(self) -> Dict:
        """获取融资融券数据"""
        url = f"{self.BASE_URL}/api/qt/stock/get"
        params = {
            "fltt": 2,
            "fields": "f130,f131,f132,f133,f134,f135,f136,f137,f138,f139,f140,f141",
            "secids": "1.000001",  # 上海市场
            "ut": "7eea3edcaed73408a5c39867bacd7abb"
        }
        
        async with self.session.get(url, params=params) as resp:
            data = await resp.json()
            return self._parse_margin(data)
    
    def _convert_symbol(self, symbol: str) -> str:
        """转换股票代码"""
        if symbol.startswith("6"):
            return f"1.{symbol}"  # 上海
        elif symbol.startswith(("0", "3")):
            return f"0.{symbol}"  # 深圳
        elif symbol.startswith("8") or symbol.startswith("4"):
            return f"0.{symbol}"  # 北交所
        return f"1.{symbol}"


class XueqiuDataSource:
    """雪球数据源"""
    
    BASE_URL = "https://stock.xueqiu.com"
    
    def __init__(self, token: str = None):
        self.token = token
        self.session = aiohttp.ClientSession()
        self.headers = {
            "Cookie": f"xq_a_token={token}" if token else ""
        }
    
    async def get_realtime_quote(self, symbol: str) -> Dict:
        """雪球实时行情"""
        url = f"{self.BASE_URL}/v5/stock/quote.json"
        params = {"symbol": symbol}
        
        async with self.session.get(
            url, params=params, headers=self.headers
        ) as resp:
            data = await resp.json()
            return data.get("data", {})
    
    async def get_kline(self, symbol: str, 
                       period: str = "day",
                       count: int = 100) -> List[Dict]:
        """雪球K线"""
        url = f"{self.BASE_URL}/v5/stock/chart/kline.json"
        params = {
            "symbol": symbol,
            "begin": int(datetime.now().timestamp() * 1000),
            "period": period,
            "type": "before",
            "count": count,
            "indicator": "kline"
        }
        
        async with self.session.get(
            url, params=params, headers=self.headers
        ) as resp:
            data = await resp.json()
            return data.get("data", {}).get("kline", [])
    
    async def get_stock_news(self, symbol: str) -> List[Dict]:
        """股票新闻"""
        url = f"{self.BASE_URL}/v5/stock/news.json"
        params = {"symbol": symbol, "size": 10}
        
        async with self.session.get(
            url, params=params, headers=self.headers
        ) as resp:
            data = await resp.json()
            return data.get("data", [])
```

## 四、监控与告警系统

```python
# monitoring/monitor.py
"""
监控与告警系统
"""
from dataclasses import dataclass
from typing import Dict, List, Callable
from datetime import datetime
from enum import Enum
import asyncio
from prometheus_client import Counter, Gauge, Histogram
import logging


class AlertLevel(Enum):
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"


@dataclass
class Alert:
    level: AlertLevel
    message: str
    source: str
    timestamp: datetime
    metadata: Dict = None


# Prometheus 指标
TRADE_COUNTER = Counter("trade_total", "Total trades", ["status"])
POSITION_GAUGE = Gauge("position_value", "Position value", ["symbol"])
RISK_SCORE_GAUGE = Gauge("risk_score", "Risk score", ["symbol"])
LATENCY_HISTOGRAM = Histogram("agent_latency", "Agent latency", ["agent"])
ERROR_COUNTER = Counter("error_total", "Total errors", ["type"])


class AlertManager:
    """告警管理器"""
    
    def __init__(self):
        self.handlers: List[Callable] = []
        self.alert_history: List[Alert] = []
        self.logger = logging.getLogger("alert")
    
    def add_handler(self, handler: Callable):
        """添加告警处理器"""
        self.handlers.append(handler)
    
    async def send_alert(self, alert: Alert):
        """发送告警"""
        self.alert_history.append(alert)
        self.logger.warning(f"[{alert.level.value}] {alert.message}")
        
        for handler in self.handlers:
            try:
                await handler(alert)
            except Exception as e:
                self.logger.error(f"Handler error: {e}")
    
    async def alert_position_limit(self, symbol: str, current_pct: float):
        """告警：持仓超限"""
        await self.send_alert(Alert(
            level=AlertLevel.WARNING,
            message=f"持仓超限: {symbol} 持仓 {current_pct*100:.1f}%",
            source="risk_manager"
        ))
    
    async def alert_stop_loss(self, symbol: str, loss_pct: float):
        """告警：触发止损"""
        await self.send_alert(Alert(
            level=AlertLevel.ERROR,
            message=f"触发止损: {symbol} 亏损 {loss_pct*100:.1f}%",
            source="risk_manager"
        ))
    
    async def alert_market_anomaly(self, reason: str):
        """告警：市场异常"""
        await self.send_alert(Alert(
            level=AlertLevel.CRITICAL,
            message=f"市场异常: {reason}",
            source="market_monitor"
        ))


class SystemMonitor:
    """系统监控"""
    
    def __init__(self):
        self.metrics = {}
    
    def record_latency(self, agent: str, latency: float):
        """记录延迟"""
        LATENCY_HISTORM.labels(agent=agent).observe(latency)
    
    def record_error(self, error_type: str):
        """记录错误"""
        ERROR_COUNTER.labels(type=error_type).inc()
    
    def record_trade(self, status: str):
        """记录交易"""
        TRADE_COUNTER.labels(status=status).inc()
    
    async def health_check(self) -> Dict:
        """健康检查"""
        return {
            "status": "healthy",
            "timestamp": datetime.now().isoformat(),
            "agents": self._check_agents(),
            "data_sources": self._check_data_sources()
        }
```

## 五、实施路线图

### Phase 1: 基础架构搭建（2周）

| 任务 | 描述 | 预计时间 |
|-----|------|---------|
| 项目结构搭建 | 创建完整的目录结构 | 1天 |
| 消息总线实现 | Redis + Kafka 集成 | 2天 |
| 缓存层实现 | Redis 缓存策略 | 2天 |
| 数据源基础接入 | 东方财富 API | 3天 |
| 基础 Agent 框架 | BaseAgent 类 | 2天 |
| LangGraph 集成 | 工作流基础 | 2天 |

### Phase 2: 核心 Agent 实现（3周）

| 任务 | 描述 | 预计时间 |
|-----|------|---------|
| MarketDataAgent | 行情数据获取与处理 | 3天 |
| TechnicalAgent | 技术分析实现 | 3天 |
| FundamentalAgent | 基本面分析 | 3天 |
| MoneyFlowAgent | 资金流向分析 | 3天 |
| RiskAgent | 风控规则引擎 | 3天 |
| DecisionFusionAgent | 决策融合 | 2天 |

### Phase 3: 中国特色功能（2周）

| 任务 | 描述 | 预计时间 |
|-----|------|---------|
| 新股过滤 | 上市天数限制 | 2天 |
| ST股票过滤 | ST股禁止买入 | 1天 |
| T+1 实现 | 日内交易限制 | 2天 |
| 涨跌停处理 | 流动性风险管理 | 2天 |
| ETF 支持 | ETF 套利/轮动 | 3天 |
| 融资融券 | 两融数据分析 | 2天 |

### Phase 4: 高级功能（3周）

| 任务 | 描述 | 预计时间 |
|-----|------|---------|
| 回测系统 | 历史数据回测 | 1周 |
| 模拟交易 | 雪球实盘模拟 | 1周 |
| 监控告警 | Prometheus + 告警 | 1周 |
| Web Dashboard | 可视化面板 | 1周 |
| LLM 增强 | 自然语言交互 | 1周 |

### Phase 5: 优化与上线（2周）

| 任务 | 描述 | 预计时间 |
|-----|------|---------|
| 性能优化 | 缓存/并发优化 | 1周 |
| 单元测试 | 核心逻辑测试 | 1周 |
| 集成测试 | 端到端测试 | 1周 |
| 部署上线 | 容器化部署 | 1周 |

## 六、配置文件

```yaml
# config/trading.yaml
app:
  name: "CN AI Hedge Fund"
  version: "1.0.0"
  env: "development"  # development/staging/production

agents:
  enabled:
    - market_data
    - technical
    - fundamental
    - money_flow
    - sentiment
    - industry
    - risk
    - decision
    - execution
  
  weights:
    technical: 0.25
    fundamental: 0.25
    money_flow: 0.20
    sentiment: 0.15
    industry: 0.15

data:
  sources:
    - name: "eastmoney"
      enabled: true
      priority: 1
    - name: "xueqiu"
      enabled: true
      priority: 2
  
  cache:
    redis:
      host: "localhost"
      port: 6379
      db: 1
    policies:
      quote: 5
      kline: 60
      financial: 3600
      money_flow: 60

llm:
  provider: "minimax"  # minimax/qwen/zhipu
  api_key: "${LLM_API_KEY}"
  model: "minimax-code"
  temperature: 0.7
  max_tokens: 2000
  enabled: true

trading:
  mode: "simulation"  # simulation/paper/live
  broker: "xueqiu"
  
  risk:
    max_position_pct: 0.20
    max_st_pct: 0.05
    max_new_stock_days: 60
    stop_loss_pct: 0.07
    max_drawdown: 0.15
    max_daily_loss: 0.05
  
  filters:
    exclude_st: true
    exclude_limit_up: false
    exclude_new_stock: true
    min_market_cap: 10000000000  # 100亿

messaging:
  redis:
    host: "localhost"
    port: 6379
    db: 0
  kafka:
    servers: "localhost:9092"
    topics:
      - quote_updates
      - analysis_results
      - trade_signals

monitoring:
  enabled: true
  prometheus:
    port: 9090
  alerts:
    - type: "position_limit"
      level: "warning"
    - type: "stop_loss"
      level: "error"
    - type: "market_crash"
      level: "critical"

execution:
  schedule:
    # 交易日 9:30-15:00
    market_open: "09:30"
    market_close: "15:00"
    
    # 分析频率
    analysis_interval: 300  # 5分钟
    rebalance_interval: 3600  # 1小时
  
  concurrency:
    max_parallel_agents: 10
    rate_limit: 100  # 每秒请求数
```

## 七、总结

本方案提供了完整的 AI Hedge Fund 多 Agent 架构设计，主要特点：

1. **分层设计**：数据层 → Agent层 → 决策层 → 执行层
2. **消息驱动**：Redis Pub/Sub + Kafka 实现异步通信
3. **LangGraph 编排**：清晰的工作流定义，支持并行/串行执行
4. **中国特色**：T+1、涨跌停、新股、ST股等规则内置
5. **可扩展性**：模块化设计，便于添加新的 Agent
6. **监控完善**：Prometheus 指标 + 告警系统

实施建议：从 Phase 1 基础架构开始，逐步迭代，确保每个阶段可交付可用功能。
