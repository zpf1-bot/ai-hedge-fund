# CN AI Hedge Fund - 中国版 AI 对冲基金系统

> 基于 DanisHack/ai-hedge-fund 改造的多 Agent 量化交易系统

## 功能特性

- 📊 **多维分析**: 技术面、基本面、资金流、舆情分析
- 🛡️ **中国特色风控**: 涨跌停、T+1、ST股票、新股申购
- 🤖 **MiniMax M2.5**: 大模型智能决策
- 📈 **LangGraph**: 多 Agent 工作流编排

## 快速开始

### 1. 配置 API Key

```bash
cd cn_ai_hedge_fund
cp .env.example .env
# 编辑 .env 填入你的 API Key
nano .env
```

### 2. 运行分析

```bash
export LLM_API_KEY="你的MiniMax密钥"
PYTHONPATH=/home/zpf/ai-hedge-fund python main.py
```

## 使用方式

### 方式一：命令行分析

```python
import asyncio
from cn_ai_hedge_fund.graph.workflow import MultiAgentWorkflow

async def main():
    workflow = MultiAgentWorkflow()
    
    # 分析股票列表
    signals = await workflow.run(watchlist=[
        "600519",  # 贵州茅台
        "000858",  # 五粮液
        "601318",  # 中国平安
    ])
    
    # 打印结果
    for s in signals:
        print(f"{s.symbol}: {s.action} (置信度: {s.confidence:.2%})")
        print(f"  理由: {s.reasoning[:80]}...")
        if s.target_price:
            print(f"  目标价: {s.target_price:.2f}")
        if s.stop_loss:
            print(f"  止损价: {s.stop_loss:.2f}")

asyncio.run(main())
```

### 方式二：单股票分析

```python
import asyncio
from cn_ai_hedge_fund.graph.workflow import MultiAgentWorkflow

async def main():
    workflow = MultiAgentWorkflow()
    
    # 分析单个股票
    signal = await workflow.analyze_single("600519")
    
    print(f"股票: {signal.symbol}")
    print(f"操作: {signal.action}")
    print(f"价格: {signal.price}")
    print(f"置信度: {signal.confidence:.2%}")
    print(f"理由: {signal.reasoning}")

asyncio.run(main())
```

### 方式三：自定义 Agent 组合

```python
import asyncio
from cn_ai_hedge_fund.agents.technical.agent import TechnicalAgent
from cn_ai_hedge_fund.agents.fundamental.agent import FundamentalAgent
from cn_ai_hedge_fund.agents.money_flow.agent import MoneyFlowAgent
from cn_ai_hedge_fund.agents.risk.agent import RiskAgent
from cn_ai_hedge_fund.agents.decision_fusion.agent import DecisionFusionAgent
from cn_ai_hedge_fund.data_sources.factory import get_data_source
from cn_ai_hedge_fund.core.models import StockQuote

async def main():
    data_source = get_data_source()
    
    # 获取行情
    quote = await data_source.get_quote("600519")
    
    # 初始化 Agents
    tech_agent = TechnicalAgent()
    fund_agent = FundamentalAgent()
    flow_agent = MoneyFlowAgent()
    risk_agent = RiskAgent()
    fusion_agent = DecisionFusionAgent()
    
    # 并行分析
    tech_result = await tech_agent.analyze(quote)
    fund_result = await fund_agent.analyze(quote)
    flow_result = await flow_agent.analyze(quote)
    risk_result = await risk_agent.analyze(quote, [])
    
    # 融合决策
    signal = fusion_agent.fuse(quote, {
        "technical": tech_result,
        "fundamental": fund_result,
        "money_flow": flow_result,
    }, risk_result)
    
    print(f"决策: {signal.action}")
    print(f"置信度: {signal.confidence:.2%}")

asyncio.run(main())
```

## 输出示例

```
============================================================
ANALYSIS RESULTS
============================================================

600519: BUY
  Price: 1650.0
  Confidence: 75.00%
  Target: 1897.5
  Stop Loss: 1534.5
  Reason: 综合得分:0.72 | 技术面看涨，5/9项指标偏多;ROE 25%表现优秀;北向资金净流入

000858: HOLD
  Price: 158.5
  Confidence: 60.00%
  Reason: 综合得分:0.55 | 技术面中性

============================================================
```

## 配置说明

### config.yaml

```yaml
llm:
  provider: "minimax"      # 模型提供商
  model: "MiniMax-M2.5"   # 模型名称
  temperature: 0.7         # 创造性程度

agents:
  technical:
    weight: 0.15          # 技术分析权重
  fundamental:
    weight: 0.30          # 基本面权重
  money_flow:
    weight: 0.20          # 资金流权重
  sentiment:
    weight: 0.15          # 舆情权重
  industry:
    weight: 0.10          # 行业权重

risk:
  max_position_pct: 0.20   # 单票最大仓位 20%
  stop_loss_pct: 0.07      # 止损 7%
  take_profit_pct: 0.15    # 止盈 15%
  exclude_st: true          # 排除ST股
  exclude_new_stock_days: 90 # 排除新股
```

## API 要求

| API | 必须 | 说明 |
|-----|------|------|
| MiniMax | ✅ | [platform.minimax.io](https://platform.minimaxi.com) |
| Tushare | ❌ | 可选，用于更丰富的数据 |

## 项目结构

```
cn_ai_hedge_fund/
├── config.py              # 配置管理
├── main.py                # 主程序入口
├── core/                  # 核心模块
│   ├── models.py          # 数据模型
│   ├── constants.py       # 常量定义
│   ├── cache.py           # Redis缓存
│   └── message_bus.py     # Kafka消息
├── data_sources/          # 数据源
│   ├── eastmoney.py       # 东方财富
│   └── factory.py         # 数据工厂
├── agents/                # Agent 模块
│   ├── technical/         # 技术分析
│   ├── fundamental/       # 基本面分析
│   ├── money_flow/        # 资金流分析
│   ├── risk/              # 风控
│   └── decision_fusion/   # 决策融合
└── graph/                 # LangGraph
    └── workflow.py        # 工作流
```

## 免责声明

⚠️ 本项目仅用于教育和研究目的，不构成金融建议，不适用于实盘交易。
