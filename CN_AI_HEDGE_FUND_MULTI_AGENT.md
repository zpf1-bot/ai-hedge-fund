# 中国版 AI Hedge Fund 多 Agent 架构改造方案

> 基于 DanisHack/ai-hedge-fund 深度改造，支持 A股/港股/ETF/融资融券

---

## 一、现状分析

### 1.1 原始项目核心特点

| 特性 | DanisHack/ai-hedge-fund |
|------|-------------------------|
| Agent框架 | LangGraph |
| 核心分析师 | 6个（技术/基本面/资金/情绪/行业/宏观） |
| LLM支持 | OpenAI/Anthropic/Groq/DeepSeek |
| 运行模式 | 单一分析/回测/模拟交易 |
| 测试覆盖 | 342个单元测试 |

### 1.2 当前方案存在的主要问题

| 维度 | 问题 | 严重程度 |
|------|------|---------|
| 架构 | 分层过于简单，缺少缓存/消息队列/监控层 | 🔴 高 |
| 数据源 | 仅支持基础行情，缺少分时/盘口/融资融券/龙虎榜 | 🔴 高 |
| AI引擎 | 过度依赖LLM，缺少量化因子融合 | 🟡 中 |
| 风控 | 缺少新股/打新/ETF/板块涨跌停等中国特色规则 | 🟡 中 |
| 核心功能 | 缺少回测引擎/监控告警/组合优化 | 🔴 高 |
| 代码实现 | 95%以上是空方法和注释 | 🔴 高 |

---

## 二、多 Agent 系统架构

### 2.1 整体架构图

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           CN AI Hedge Fund 多 Agent 系统                     │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                        接入层 (API Gateway)                          │   │
│  │                   Nginx / FastAPI / WebSocket                        │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                    │                                       │
│                                    ▼                                       │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                       编排层 (LangGraph)                            │   │
│  │                                                                       │   │
│  │    ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐    │   │
│  │    │ 数据收集  │───▶│ 多Agent  │───▶│ 决策融合  │───▶│ 执行调度  │    │   │
│  │    │  Agent   │    │   并行    │    │   Agent  │    │   Agent  │    │   │
│  │    └──────────┘    └──────────┘    └──────────┘    └──────────┘    │   │
│  │         │               │               │               │          │   │
│  │         ▼               ▼               ▼               ▼          │   │
│  │    ┌─────────────────────────────────────────────────────────┐    │   │
│  │    │                    StateGraph 状态管理                    │    │   │
│  │    └─────────────────────────────────────────────────────────┘    │   │
│  │                                                                       │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                    │                                       │
│         ┌──────────────────────────┼──────────────────────────┐          │
│         ▼                          ▼                          ▼          │
│  ┌─────────────┐          ┌─────────────┐          ┌─────────────┐     │
│  │   数据层     │          │   分析层     │          │   执行层     │     │
│  │              │          │              │          │              │     │
│  │ 行情/财务/   │          │ 7个核心Agent │          │ 模拟/实盘    │     │
│  │ 资金/舆情    │          │ + 决策融合   │          │ 订单管理     │     │
│  │              │          │              │          │              │     │
│  └─────────────┘          └─────────────┘          └─────────────┘     │
│                                                                       │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                       基础设施层                                     │   │
│  │    Redis缓存 │ Kafka消息队列 │ MySQL持久化 │ Prometheus监控       │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 2.2 核心 Agent 列表

| Agent | 职责 | 分析维度 | 输出 |
|-------|------|----------|------|
| **MarketDataAgent** | 市场数据获取 | 实时行情/分时/盘口 | Quote数据 |
| **TechnicalAgent** | 技术分析 | K线形态/均线/MACD/KDJ | 技术信号 |
| **FundamentalAgent** | 基本面分析 | 财务指标/ROE/EPS | 估值评分 |
| **MoneyFlowAgent** | 资金流向分析 | 北向资金/主力资金/融资融券 | 资金信号 |
| **SentimentAgent** | 舆情分析 | 新闻/研报/股吧情绪 | 情绪指标 |
| **IndustryAgent** | 行业分析 | 行业周期/景气度/政策 | 行业评级 |
| **RiskAgent** | 风险评估 | 涨跌停/T+1/ST/退市 | 风险信号 |
| **DecisionFusionAgent** | 决策融合 | 多源信号加权 | 最终决策 |
| **ExecutionAgent** | 执行调度 | 订单管理/成交回调 | 执行结果 |

---

## 三、LangGraph 工作流设计

### 3.1 主工作流

```python
from langgraph.graph import StateGraph, END
from typing import TypedDict, List, Optional
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum

class TradeAction(Enum):
    BUY = "buy"
    SELL = "sell"
    HOLD = "hold"

@dataclass
class AgentState:
    """工作流状态"""
    # 输入
    symbols: List[str] = field(default_factory=list)
    watchlist: List[str] = field(default_factory=list)
    
    # 数据收集
    market_data: dict = field(default_factory=dict)
    financial_data: dict = field(default_factory=dict)
    money_flow_data: dict = field(default_factory=dict)
    sentiment_data: dict = field(default_factory=dict)
    
    # Agent分析结果
    technical_results: dict = field(default_factory=dict)
    fundamental_results: dict = field(default_factory=dict)
    money_flow_results: dict = field(default_factory=dict)
    sentiment_results: dict = field(default_factory=dict)
    industry_results: dict = field(default_factory=dict)
    risk_results: dict = field(default_factory=dict)
    
    # 融合结果
    fusion_results: dict = field(default_factory=dict)
    
    # 最终决策
    signals: List[dict] = field(default_factory=list)
    executed_orders: List[dict] = field(default_factory=list)
    
    # 元数据
    timestamp: datetime = field(default_factory=datetime.now)
    errors: List[str] = field(default_factory=list)


# 构建工作流
def create_workflow() -> StateGraph:
    workflow = StateGraph(AgentState)
    
    # 节点注册
    workflow.add_node("collect_data", data_collection_node)
    workflow.add_node("parallel_analysis", parallel_analysis_node)
    workflow.add_node("risk_check", risk_check_node)
    workflow.add_node("decision_fusion", decision_fusion_node)
    workflow.add_node("execute_orders", execution_node)
    
    # 边定义
    workflow.set_entry_point("collect_data")
    workflow.add_edge("collect_data", "parallel_analysis")
    workflow.add_edge("parallel_analysis", "risk_check")
    workflow.add_edge("risk_check", "decision_fusion")
    workflow.add_edge("decision_fusion", "execute_orders")
    workflow.add_edge("execute_orders", END)
    
    return workflow.compile()
```

### 3.2 数据收集节点

```python
async def data_collection_node(state: AgentState) -> AgentState:
    """并行收集多源数据"""
    
    # 并行获取所有数据
    tasks = [
        market_agent.get_quotes(state.watchlist),      # 实时行情
        financial_agent.get_financials(state.watchlist), # 财务数据
        money_flow_agent.get_flows(state.watchlist),   # 资金流向
        sentiment_agent.get_sentiment(state.watchlist), # 舆情数据
    ]
    
    results = await asyncio.gather(*tasks, return_exceptions=True)
    
    state.market_data = results[0]
    state.financial_data = results[1]
    state.money_flow_data = results[2]
    state.sentiment_data = results[3]
    
    return state
```

### 3.3 并行分析节点

```python
async def parallel_analysis_node(state: AgentState) -> AgentState:
    """6个Agent并行分析"""
    
    # 构造分析任务
    tasks = []
    for symbol in state.watchlist:
        quote = state.market_data.get(symbol)
        financial = state.financial_data.get(symbol)
        money_flow = state.money_flow_data.get(symbol)
        sentiment = state.sentiment_data.get(symbol)
        
        tasks.extend([
            technical_agent.analyze(quote),
            fundamental_agent.analyze(financial),
            money_flow_agent.analyze(money_flow),
            sentiment_agent.analyze(sentiment),
            industry_agent.analyze(symbol, quote),
            risk_agent.analyze(quote, state.positions),
        ])
    
    # 并行执行
    results = await asyncio.gather(*tasks, return_exceptions=True)
    
    # 整理结果
    for i, symbol in enumerate(state.watchlist):
        offset = i * 6
        state.technical_results[symbol] = results[offset + 0]
        state.fundamental_results[symbol] = results[offset + 1]
        state.money_flow_results[symbol] = results[offset + 2]
        state.sentiment_results[symbol] = results[offset + 3]
        state.industry_results[symbol] = results[offset + 4]
        state.risk_results[symbol] = results[offset + 5]
    
    return state
```

### 3.4 决策融合节点

```python
async def decision_fusion_node(state: AgentState) -> AgentState:
    """多信号融合决策"""
    
    for symbol in state.watchlist:
        # 获取各维度信号
        tech = state.technical_results.get(symbol, {})
        fundamental = state.fundamental_results.get(symbol, {})
        money_flow = state.money_flow_results.get(symbol, {})
        sentiment = state.sentiment_results.get(symbol, {})
        industry = state.industry_results.get(symbol, {})
        
        # 权重配置
        weights = {
            'technical': 0.15,
            'fundamental': 0.30,
            'money_flow': 0.20,
            'sentiment': 0.15,
            'industry': 0.10,
        }
        
        # 加权计算综合得分
        score = (
            weights['technical'] * tech.get('score', 0.5) +
            weights['fundamental'] * fundamental.get('score', 0.5) +
            weights['money_flow'] * money_flow.get('score', 0.5) +
            weights['sentiment'] * sentiment.get('score', 0.5) +
            weights['industry'] * industry.get('score', 0.5)
        )
        
        # 生成信号
        if score >= 0.7:
            action = TradeAction.BUY
        elif score <= 0.3:
            action = TradeAction.SELL
        else:
            action = TradeAction.HOLD
        
        state.fusion_results[symbol] = {
            'action': action,
            'score': score,
            'confidence': abs(score - 0.5) * 2,
            'reasoning': f"技术{tech.get('signal')}/基本面{fundamental.get('signal')}/资金{money_flow.get('signal')}"
        }
    
    return state
```

---

## 四、核心 Agent 实现

### 4.1 MarketDataAgent - 市场数据

```python
class MarketDataAgent:
    """市场数据获取Agent"""
    
    def __init__(self, config: DataSourceConfig):
        self.sources = {
            'eastmoney': EastMoneySource(),
            'tushare': TushareSource(config.tushare_token),
            'hkstock': HKStockSource(),
        }
        self.cache = RedisCache()
    
    async def get_quotes(self, symbols: List[str]) -> Dict[str, StockQuote]:
        """获取实时行情"""
        
        results = {}
        
        # 分类处理（A股/港股）
        a_stock, hk_stock = self._classify_symbols(symbols)
        
        # 并行获取
        if a_stock:
            em_data = await self._fetch_eastmoney(a_stock)
            results.update(em_data)
        
        if hk_stock:
            hk_data = await self._fetch_hkstock(hk_stock)
            results.update(hk_data)
        
        return results
    
    async def get_minute_bars(self, symbol: str, days: int = 5) -> List[MinuteBar]:
        """获取分时数据"""
        
        # 优先从缓存获取
        cache_key = f"minute:{symbol}:{days}"
        cached = await self.cache.get(cache_key)
        if cached:
            return cached
        
        # 调用API获取
        bars = await self._fetch_minute_bars(symbol, days)
        
        # 存入缓存
        await self.cache.setex(cache_key, 300, bars)  # 5分钟缓存
        
        return bars
    
    async def get_order_book(self, symbol: str) -> OrderBook:
        """获取十档盘口"""
        return await self.sources['eastmoney'].get_order_book(symbol)
    
    async def get_market_status(self) -> MarketStatus:
        """获取市场状态（开盘/收盘/集合竞价）"""
        now = datetime.now()
        
        # A股交易时间
        a_stock_time = (
            (now.hour == 9 and now.minute >= 30) or
            (9 < now.hour < 11) or
            (now.hour == 11 and now.minute <= 30) or
            (now.hour > 13 and now.hour < 15) or
            (now.hour == 15 and now.minute == 0)
        )
        
        return {
            'a_stock_open': a_stock_time,
            'timestamp': now
        }
```

### 4.2 TechnicalAgent - 技术分析

```python
class TechnicalAgent:
    """技术分析Agent"""
    
    def __init__(self, llm_client: LLMClient):
        self.llm = llm_client
        self.indicators = TechnicalIndicators()
    
    async def analyze(self, quote: StockQuote) -> TechnicalResult:
        """技术分析"""
        
        # 1. 计算技术指标
        minute_bars = await market_agent.get_minute_bars(quote.symbol, days=5)
        daily_bars = await market_agent.get_daily_bars(quote.symbol, days=60)
        
        # 指标计算
        ma5 = self.indicators.ma(daily_bars, 5)
        ma10 = self.indicators.ma(daily_bars, 10)
        ma20 = self.indicators.ma(daily_bars, 20)
        macd = self.indicators.macd(daily_bars)
        kdj = self.indicators.kdj(daily_bars)
        boll = self.indicators.boll(daily_bars)
        volume_ratio = self.indicators.volume_ratio(daily_bars)
        
        # 2. 形态识别
        pattern = self.indicators.recognize_pattern(daily_bars)
        
        # 3. LLM综合判断
        prompt = f"""
你是技术分析专家。请分析以下股票的技术面：

股票：{quote.symbol} {quote.name}
当前价格：{quote.price}
涨跌幅：{quote.change_pct}%

技术指标：
- MA5: {ma5['value']:.2f}, MA10: {ma10['value']:.2f}, MA20: {ma20['value']:.2f}
- MACD: {macd['value']:.4f}, Signal: {macd['signal']:.4f}
- KDJ: K={kdj['k']:.2f}, D={kdj['d']:.2f}, J={kdj['j']:.2f}
- 布林带: 上轨{boll['upper']:.2f}, 中轨{boll['middle']:.2f}, 下轨{boll['lower']:.2f}
- 量比: {volume_ratio:.2f}

K线形态：{pattern}

请给出：
1. 技术信号（买入/卖出/观望）
2. 置信度（0-1）
3. 关键支撑位和压力位
4. 短期走势判断
"""
        
        llm_result = await self.llm.chat(prompt)
        
        return TechnicalResult(
            symbol=quote.symbol,
            signal=self._parse_signal(llm_result),
            confidence=self._parse_confidence(llm_result),
            indicators={
                'ma5': ma5, 'ma10': ma10, 'ma20': ma20,
                'macd': macd, 'kdj': kdj, 'boll': boll
            },
            pattern=pattern,
            llm_reasoning=llm_result
        )
```

### 4.3 MoneyFlowAgent - 资金流向

```python
class MoneyFlowAgent:
    """资金流向分析Agent"""
    
    def __init__(self, data_source: CNDataSource):
        self.data = data_source
    
    async def analyze(self, symbol: str) -> MoneyFlowResult:
        """资金流向分析"""
        
        # 1. 获取北向资金数据
        north_flow = await self.data.get_north_money_flow(symbol)
        
        # 2. 获取主力资金数据
        main_flow = await self.data.get_main_money_flow(symbol)
        
        # 3. 获取融资融券数据
        margin = await self.data.get_margin_data(symbol)
        
        # 4. 龙虎榜数据
        longhub = await self.data.get_longhub_data(symbol)
        
        # 5. 综合评分
        score = self._calculate_score(north_flow, main_flow, margin)
        
        return MoneyFlowResult(
            symbol=symbol,
            north_money=north_flow,
            main_money=main_flow,
            margin=margin,
            longhub=longhub,
            score=score,
            signal=self._determine_signal(score)
        )
    
    def _calculate_score(self, north, main, margin) -> float:
        """计算资金流向得分"""
        
        # 北向资金评分
        north_score = 0.5
        if north.get('direction') == 'buy':
            north_score = 0.7
            if north.get('continuous_days', 0) >= 3:
                north_score = 0.9
        
        # 主力资金评分
        main_score = 0.5
        if main.get('net_inflow') > 0:
            main_score = 0.6 + min(main.get('net_inflow') / 1e8, 0.3)
        
        # 融资融券评分
        margin_score = 0.5
        if margin:
            if margin.get('margin_balance', 0) > margin.get('short_balance', 0):
                margin_score = 0.6
        
        # 加权
        return north_score * 0.4 + main_score * 0.35 + margin_score * 0.25
```

### 4.4 RiskAgent - 风险评估

```python
class RiskAgent:
    """风险评估Agent - 中国股市特色风控"""
    
    def __init__(self, config: RiskConfig):
        self.config = config
        
        # A股涨跌幅配置
        self.LIMIT_UP_NORMAL = 0.10    # 普通股 10%
        self.LIMIT_UP_ST = 0.05        # ST股 5%
        self.LIMIT_UP_KC = 0.20        # 科创板 20%
        self.LIMIT_UP_CHINEXT = 0.20   # 创业板 20%
        
        # 行业涨跌停阈值
        self.industry_limit_pct = 0.09
    
    async def analyze(self, quote: StockQuote, positions: List[dict]) -> RiskResult:
        """风险分析"""
        
        checks = []
        
        # 1. 涨跌停检查
        limit_check = self._check_limit(quote)
        checks.append(limit_check)
        
        # 2. ST股票检查
        st_check = self._check_st(quote)
        checks.append(st_check)
        
        # 3. 新股检查
        new_check = self._check_new_stock(quote)
        checks.append(new_check)
        
        # 4. 停牌检查
        suspend_check = self._check_suspended(quote)
        checks.append(suspend_check)
        
        # 5. 持仓集中度检查
        concentration_check = self._check_concentration(quote.symbol, positions)
        checks.append(concentration_check)
        
        # 6. T+1 检查
        t1_check = self._check_t1(quote.symbol, positions)
        checks.append(t1_check)
        
        # 7. 板块涨跌停检查
        industry_check = await self._check_industry_limit(quote)
        checks.append(industry_check)
        
        # 8. 退市风险检查
        delist_check = self._check_delist_risk(quote)
        checks.append(delist_check)
        
        # 综合判定
        passed = all(c.passed for c in checks)
        risk_level = self._calculate_risk_level(checks)
        
        return RiskResult(
            symbol=quote.symbol,
            passed=passed,
            checks=checks,
            risk_level=risk_level,
            block_reason=self._get_block_reason(checks)
        )
    
    def _check_limit(self, quote: StockQuote) -> RiskCheck:
        """涨跌停检查"""
        
        # 判断股票类型
        if quote.symbol.startswith('68'):  # 科创板
            limit_pct = self.LIMIT_UP_KC
        elif quote.symbol.startswith('30'):  # 创业板
            limit_pct = self.LIMIT_UP_CHINEXT
        elif quote.is_st:
            limit_pct = self.LIMIT_UP_ST
        else:
            limit_pct = self.LIMIT_UP_NORMAL
        
        # 涨停检查
        if quote.change_pct >= limit_pct - 0.001:
            return RiskCheck(
                passed=False,
                check_type='limit_up',
                message=f"涨停无法买入（{limit_pct*100}%）"
            )
        
        # 跌停检查
        if quote.change_pct <= -limit_pct + 0.001:
            return RiskCheck(
                passed=False,
                check_type='limit_down',
                message=f"跌停无法卖出（{-limit_pct*100}%）"
            )
        
        return RiskCheck(passed=True, check_type='limit')
    
    def _check_t1(self, symbol: str, positions: List[dict]) -> RiskCheck:
        """T+1检查"""
        
        # 查找当前持仓
        for pos in positions:
            if pos['symbol'] == symbol:
                buy_date = pos.get('buy_date')
                if buy_date:
                    buy_date = datetime.fromisoformat(buy_date) if isinstance(buy_date, str) else buy_date
                    today = datetime.now().date()
                    
                    if buy_date.date() == today:
                        return RiskCheck(
                            passed=False,
                            check_type='t1',
                            message="T+1限制：当日买入不能卖出"
                        )
        
        return RiskCheck(passed=True, check_type='t1')
    
    def _check_concentration(self, symbol: str, positions: List[dict]) -> RiskCheck:
        """持仓集中度检查"""
        
        total_value = sum(p.get('value', 0) for p in positions)
        
        for pos in positions:
            if pos['symbol'] == symbol:
                pct = pos.get('value', 0) / total_value if total_value > 0 else 0
                
                if pct >= self.config.max_position_pct:
                    return RiskCheck(
                        passed=False,
                        check_type='concentration',
                        message=f"持仓超限：{pct*100:.1f}% > {self.config.max_position_pct*100}%"
                    )
        
        return RiskCheck(passed=True, check_type='concentration')
```

---

## 五、中国股市特色模块

### 5.1 ETF套利模块

```python
class ETFArbitrageAgent:
    """ETF套利Agent"""
    
    async def find_arbitrage_opportunities(self) -> List[ArbitrageOpportunity]:
        """寻找ETF套利机会"""
        
        opportunities = []
        
        # 监控ETF溢价率
        etf_list = await self.data.get_etf_list()
        
        for etf in etf_list:
            # 获取ETF实时净值
            iopv = await self.data.get_etf_iopv(etf['symbol'])
            
            # 获取ETF实时价格
            quote = await self.data.get_quote(etf['symbol'])
            
            # 计算溢价率
            premium = (quote.price - iopv) / iopv
            
            # 套利阈值
            if abs(premium) > self.config.arbitrage_threshold:
                opportunities.append(ArbitrageOpportunity(
                    symbol=etf['symbol'],
                    iopv=iopv,
                    price=quote.price,
                    premium=premium,
                    action='buy' if premium < 0 else 'sell'
                ))
        
        return opportunities
```

### 5.2 融资融券模块

```python
class MarginTradingAgent:
    """融资融券Agent"""
    
    async def analyze_margin_opportunity(self, symbol: str) -> MarginAnalysis:
        """融资融券机会分析"""
        
        margin = await self.data.get_margin_data(symbol)
        
        # 融资余额占比
        margin_ratio = margin.get('margin_balance', 0) / margin.get('total_market_cap', 1)
        
        # 融资买入信号
        signal = 'neutral'
        if margin.get('margin_increase_rate', 0) > 0.1:
            signal = 'margin_buy'  # 融资买入增加
        elif margin.get('short_increase_rate', 0) > 0.1:
            signal = 'short_sell'  # 融券卖出增加
        
        return MarginAnalysis(
            symbol=symbol,
            margin_balance=margin.get('margin_balance', 0),
            short_balance=margin.get('short_balance', 0),
            margin_ratio=margin_ratio,
            signal=signal
        )
```

### 5.3 新股打新模块

```python
class IPOAgent:
    """新股打新Agent"""
    
    async def find_ipo_opportunities(self) -> List[IPOOpportunity]:
        """寻找打新机会"""
        
        # 获取今日可申购新股
        ipo_list = await self.data.get_today_ipo()
        
        opportunities = []
        
        for ipo in ipo_list:
            # 检查申购额度
            quota = await self.data.get_purchase_quota()
            
            # 估算中签率
            win_rate = self._estimate_win_rate(ipo, quota)
            
            # 估算收益
            expected_return = self._calculate_expected_return(ipo, win_rate)
            
            if expected_return > self.config.min_ipo_return:
                opportunities.append(IPOOpportunity(
                    symbol=ipo['symbol'],
                    name=ipo['name'],
                    price=ipo['price'],
                    quota=quota,
                    win_rate=win_rate,
                    expected_return=expected_return
                ))
        
        return opportunities
    
    def _estimate_win_rate(self, ipo: dict, quota: int) -> float:
        """估算中签率"""
        # 基于发行规模和申购热度估算
        base_rate = 0.001  # 基础中签率万分之一
        scale_factor = ipo.get('issue_scale', 1e8) / 1e8
        
        return base_rate * scale_factor
```

---

## 六、基础设施设计

### 6.1 缓存架构

```python
class CacheStrategy:
    """多级缓存策略"""
    
    # 缓存配置
    CACHE_TTL = {
        'quote': 5,           # 行情 5秒
        'minute_bar': 300,   # 分时 5分钟
        'daily_bar': 3600,   # 日线 1小时
        'financial': 86400,  # 财务 1天
        'north_money': 60,   # 北向 1分钟
        'sentiment': 900,     # 舆情 15分钟
    }
    
    async def get_quote_with_cache(self, symbol: str) -> StockQuote:
        """带缓存的行情获取"""
        
        cache_key = f"quote:{symbol}"
        
        # L1: 内存缓存
        cached = self.l1_cache.get(cache_key)
        if cached:
            return cached
        
        # L2: Redis缓存
        cached = await self.redis.get(cache_key)
        if cached:
            self.l1_cache.set(cache_key, cached, ttl=5)
            return cached
        
        # 获取原始数据
        quote = await self.data_source.get_quote(symbol)
        
        # 写入缓存
        await self.redis.setex(cache_key, 5, quote)
        self.l1_cache.set(cache_key, quote, ttl=5)
        
        return quote
```

### 6.2 消息队列

```python
class MessageBus:
    """Kafka消息总线"""
    
    TOPICS = {
        'market_data': 'cn-hf-market-data',
        'signals': 'cn-hf-signals',
        'orders': 'cn-hf-orders',
        'executions': 'cn-hf-executions',
        'alerts': 'cn-hf-alerts',
    }
    
    async def publish_signal(self, signal: dict):
        """发布交易信号"""
        await self.producer.send(
            self.TOPICS['signals'],
            key=signal['symbol'],
            value=signal
        )
    
    async def subscribe_signals(self):
        """订阅交易信号"""
        consumer = KafkaConsumer(
            self.TOPICS['signals'],
            bootstrap_servers=self.config.kafka_servers
        )
        
        async for msg in consumer:
            yield json.loads(msg.value)
```

### 6.3 监控告警

```python
class MonitoringAgent:
    """监控告警Agent"""
    
    METRICS = [
        'signal_generated',      # 信号生成
        'order_executed',        # 订单执行
        'order_failed',          # 订单失败
        'position_changed',      # 持仓变化
        'risk_triggered',        # 风险触发
        'api_latency',           # API延迟
    ]
    
    async def check_and_alert(self):
        """检查并告警"""
        
        # 检查持仓风险
        await self._check_position_risk()
        
        # 检查资金异动
        await self._check_capital_movement()
        
        # 检查API异常
        await self._check_api_errors()
        
        # 检查交易异常
        await self._check_trading_anomalies()
    
    async def _check_position_risk(self):
        """检查持仓风险"""
        
        positions = await self.portfolio.get_positions()
        
        for pos in positions:
            # 单票亏损超阈值
            if pos.get('unrealized_pct', 0) < -self.config.stop_loss_pct:
                await self.send_alert(
                    level='critical',
                    title='止损触发',
                    message=f"{pos['symbol']}亏损{pos['unrealized_pct']*100:.1f}%"
                )
            
            # 持仓集中度超限
            total_value = sum(p.get('value', 0) for p in positions)
            if pos.get('value', 0) / total_value > self.config.max_position_pct:
                await self.send_alert(
                    level='warning',
                    title='持仓超限',
                    message=f"{pos['symbol']}占比{pos['value']/total_value*100:.1f}%"
                )
```

---

## 七、配置文件

```yaml
# config.yaml
app:
  name: "CN AI Hedge Fund"
  version: "1.0.0"
  env: "development"  # development/staging/production

data:
  sources:
    - name: "eastmoney"
      enabled: true
      priority: 1
    - name: "tushare"
      enabled: true
      token: "${TUSHARE_TOKEN}"
      priority: 2
    - name: "hkstock"
      enabled: true
      priority: 3

llm:
  provider: "minimax"  # minimax/qwen/zhipu/wenxin
  api_key: "${LLM_API_KEY}"
  model: "abab6.5s-chat"
  temperature: 0.7
  max_tokens: 2000

agents:
  technical:
    enabled: true
    weight: 0.15
  fundamental:
    enabled: true
    weight: 0.30
  money_flow:
    enabled: true
    weight: 0.20
  sentiment:
    enabled: true
    weight: 0.15
  industry:
    enabled: true
    weight: 0.10
  risk:
    enabled: true
    veto_power: true  # 一票否决权

risk:
  max_position_pct: 0.20        # 单票最大 20%
  max_industry_pct: 0.40        # 行业最大 40%
  max_portfolio_stocks: 8        # 最多持有8只
  stop_loss_pct: 0.07           # 止损 7%
  take_profit_pct: 0.15         # 止盈 15%
  exclude_st: true              # 排除ST股
  exclude_new_stock_days: 90    # 排除上市不足90天的新股

trading:
  mode: "simulation"  # simulation/paper/live
  broker: "xueqiu"
  initial_capital: 1000000  # 100万
  commission: 0.0003  # 万三手续费
  stamp_duty: 0.001    # 千一印花税（卖出）

infrastructure:
  redis:
    host: "localhost"
    port: 6379
    db: 0
  kafka:
    servers:
      - "localhost:9092"
  mysql:
    host: "localhost"
    port: 3306
    database: "cn_hf"

monitoring:
  enabled: true
  prometheus_port: 9090
  alert_webhook: "${ALERT_WEBHOOK}"
```

---

## 八、实施路线图

### Phase 1: 基础架构 (2周)

| 任务 | 描述 | 交付物 |
|------|------|--------|
| 项目初始化 | Poetry依赖管理、目录结构 | pyproject.toml |
| 配置中心 | YAML配置加载、环境变量 | config.py |
| 日志模块 | 结构化日志、请求追踪 | logger.py |
| 缓存层 | Redis缓存实现 | cache.py |
| 消息总线 | Kafka集成 | message_bus.py |

### Phase 2: 核心Agent (3周)

| 任务 | 描述 | 交付物 |
|------|------|--------|
| 数据源 | 东方财富/Tushare API | data_sources/ |
| 技术Agent | 指标计算+K线形态 | technical_agent.py |
| 基本面Agent | 财务分析+估值 | fundamental_agent.py |
| 资金流Agent | 北向/主力/融资融券 | money_flow_agent.py |
| 情绪Agent | 新闻舆情分析 | sentiment_agent.py |

### Phase 3: 中国特色 (2周)

| 任务 | 描述 | 交付物 |
|------|------|--------|
| 风控Agent | 涨跌停/T+1/ST规则 | risk_agent.py |
| ETF套利 | 溢价率监控 | etf_agent.py |
| 融资融券 | 两融数据分析 | margin_agent.py |
| 新股打新 | 打新额度管理 | ipo_agent.py |
| 港股支持 | 港股行情/交易 | hkstock_agent.py |

### Phase 4: 高级功能 (3周)

| 任务 | 描述 | 交付物 |
|------|------|--------|
| LangGraph编排 | 多Agent工作流 | graph/workflow.py |
| 回测引擎 | 历史回测系统 | backtest/engine.py |
| 模拟交易 | 虚拟组合管理 | paper_trading/ |
| 组合优化 | 仓位管理优化 | optimizer/ |
| 监控告警 | Prometheus+Grafana | monitoring/ |

### Phase 5: 优化上线 (2周)

| 任务 | 描述 | 交付物 |
|------|------|--------|
| 性能优化 | 异步并发、缓存命中率 | 性能报告 |
| 单元测试 | 核心逻辑测试 | tests/ |
| API文档 | FastAPI docs | OpenAPI spec |
| 部署配置 | Docker + K8s | Dockerfile |

---

## 九、代码量估算

| 模块 | 文件 | 预估行数 |
|------|------|---------|
| **数据层** | eastmoney.py, tushare.py, hkstock.py, cache.py | 1200 |
| **Agent层** | 7个Agent + fusion + execution | 2500 |
| **风控** | cn_rules.py, position_manager.py | 800 |
| **策略** | momentum.py, north_money.py, etf_arbitrage.py | 800 |
| **回测** | engine.py, simulator.py, analyzer.py | 1500 |
| **基础设施** | config.py, logger.py, message_bus.py, monitor.py | 800 |
| **测试** | 50+ 测试用例 | 2000 |
| **总计** | | **9600+** |

---

## 十、总结

本方案基于 DanisHack/ai-hedge-fund 的多 Agent 架构，针对中国股市特色进行了深度改造：

1. **架构升级** - 引入 LangGraph 实现复杂工作流，支持并行/串行/条件分支
2. **Agent扩展** - 新增 MoneyFlow/Risk/Industry/ETF/Margin/IPO 等中国特色 Agent
3. **数据丰富** - 支持分时/盘口/融资融券/龙虎榜/ETF净值等多维数据
4. **风控完善** - 覆盖涨跌停/T+1/ST/新股/板块联动/退市等中国特色规则
5. **功能完备** - 新增回测引擎、模拟交易、监控告警、组合优化等核心功能

预计开发周期：**12周**，代码量 **9600+** 行。

---

> 免责声明：本项目仅用于教育和研究目的，不构成金融建议，不适用于实盘交易。
