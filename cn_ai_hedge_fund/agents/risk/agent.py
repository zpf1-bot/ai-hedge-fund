"""Risk control agent"""

from datetime import datetime
from typing import Any, Dict, List, Optional

from cn_ai_hedge_fund.config import settings
from cn_ai_hedge_fund.core.constants import LIMIT_DOWN_PCT, LIMIT_UP_PCT, RiskLevel
from cn_ai_hedge_fund.core.models import (
    AnalysisResult,
    Position,
    RiskCheck,
    RiskResult,
    StockQuote,
)
from cn_ai_hedge_fund.data_sources.factory import get_data_source
from cn_ai_hedge_fund.logger import logger


class RiskAgent:
    """Risk control agent for Chinese stock market"""
    
    def __init__(self, config: dict = None):
        self.config = config or {}
        self.risk_config = settings.risk
    
    def _get_stock_type(self, symbol: str) -> str:
        """Get stock type for limit calculation"""
        if symbol.startswith("688"):
            return "kc"
        elif symbol.startswith("30"):
            return "chinesext"
        return "default"
    
    async def analyze(
        self,
        quote: StockQuote,
        positions: List[Position] = None,
    ) -> RiskResult:
        """Analyze risk for a stock"""
        
        checks = []
        
        limit_check = self._check_limit(quote)
        checks.append(limit_check)
        
        st_check = self._check_st(quote)
        checks.append(st_check)
        
        new_stock_check = await self._check_new_stock(quote)
        checks.append(new_stock_check)
        
        suspended_check = self._check_suspended(quote)
        checks.append(suspended_check)
        
        if positions:
            concentration_check = self._check_concentration(quote.symbol, positions)
            checks.append(concentration_check)
            
            t1_check = self._check_t1(quote.symbol, positions)
            checks.append(t1_check)
        
        passed = all(c.passed for c in checks)
        risk_level = self._calculate_risk_level(checks)
        
        return RiskResult(
            symbol=quote.symbol,
            passed=passed,
            risk_level=risk_level,
            checks=checks,
            block_reason=self._get_block_reason(checks),
        )
    
    def _check_limit(self, quote: StockQuote) -> RiskCheck:
        """Check limit up/down"""
        
        stock_type = self._get_stock_type(quote.symbol)
        
        if quote.is_st:
            limit_pct = LIMIT_UP_PCT["st"]
        elif stock_type in LIMIT_UP_PCT:
            limit_pct = LIMIT_UP_PCT[stock_type]
        else:
            limit_pct = LIMIT_UP_PCT["default"]
        
        if quote.limit_up:
            return RiskCheck(
                passed=False,
                check_type="limit_up",
                message=f"涨停无法买入（{limit_pct*100}%）",
                details={"limit_pct": limit_pct},
            )
        
        if quote.limit_down:
            return RiskCheck(
                passed=False,
                check_type="limit_down",
                message=f"跌停无法卖出（{-limit_pct*100}%）",
                details={"limit_pct": -limit_pct},
            )
        
        return RiskCheck(passed=True, check_type="limit", message="通过")
    
    def _check_st(self, quote: StockQuote) -> RiskCheck:
        """Check ST stock"""
        
        if self.risk_config.exclude_st and quote.is_st:
            return RiskCheck(
                passed=False,
                check_type="st_stock",
                message="ST股票禁止买入",
                details={"is_st": quote.is_st},
            )
        
        return RiskCheck(passed=True, check_type="st_stock", message="通过")
    
    async def _check_new_stock(self, quote: StockQuote) -> RiskCheck:
        """Check new stock restriction"""
        
        exclude_days = self.risk_config.exclude_new_stock_days
        
        if exclude_days <= 0:
            return RiskCheck(passed=True, check_type="new_stock", message="通过")
        
        data_source = get_data_source()
        try:
            daily_bars = await data_source.get_daily_bars(
                quote.symbol,
                limit=exclude_days + 10,
            )
            
            if len(daily_bars) < exclude_days:
                return RiskCheck(
                    passed=False,
                    check_type="new_stock",
                    message=f"上市不足{exclude_days}天，禁止买入",
                    details={"listed_days": len(daily_bars)},
                )
        
        except Exception as e:
            logger.warning(f"Failed to check new stock for {quote.symbol}: {e}")
        
        return RiskCheck(passed=True, check_type="new_stock", message="通过")
    
    def _check_suspended(self, quote: StockQuote) -> RiskCheck:
        """Check if stock is suspended"""
        
        if quote.is_halted:
            return RiskCheck(
                passed=False,
                check_type="suspended",
                message="股票停牌中，无法交易",
                details={"is_halted": True},
            )
        
        return RiskCheck(passed=True, check_type="suspended", message="通过")
    
    def _check_concentration(self, symbol: str, positions: List[Position]) -> RiskCheck:
        """Check position concentration"""
        
        if not positions:
            return RiskCheck(passed=True, check_type="concentration", message="通过")
        
        total_value = sum(p.market_value for p in positions)
        
        for pos in positions:
            if pos.symbol == symbol:
                pct = pos.market_value / total_value if total_value > 0 else 0
                
                if pct >= self.risk_config.max_position_pct:
                    return RiskCheck(
                        passed=False,
                        check_type="concentration",
                        message=f"持仓已超{self.risk_config.max_position_pct*100}%",
                        details={"current_pct": pct, "max_pct": self.risk_config.max_position_pct},
                    )
        
        return RiskCheck(passed=True, check_type="concentration", message="通过")
    
    def _check_t1(self, symbol: str, positions: List[Position]) -> RiskCheck:
        """Check T+1 restriction"""
        
        for pos in positions:
            if pos.symbol == symbol:
                buy_date = pos.buy_date
                if buy_date:
                    buy_date_obj = datetime.strptime(buy_date, "%Y-%m-%d").date() if isinstance(buy_date, str) else buy_date
                    today = datetime.now().date()
                    
                    if buy_date_obj == today:
                        return RiskCheck(
                            passed=False,
                            check_type="t1",
                            message="T+1限制：当日买入不能卖出",
                            details={"buy_date": buy_date},
                        )
        
        return RiskCheck(passed=True, check_type="t1", message="通过")
    
    def _calculate_risk_level(self, checks: List[RiskCheck]) -> str:
        """Calculate overall risk level"""
        
        failed_count = sum(1 for c in checks if not c.passed)
        
        if failed_count >= 3:
            return RiskLevel.CRITICAL.value
        elif failed_count >= 2:
            return RiskLevel.HIGH.value
        elif failed_count >= 1:
            return RiskLevel.MEDIUM.value
        else:
            return RiskLevel.LOW.value
    
    def _get_block_reason(self, checks: List[RiskCheck]) -> str:
        """Get block reason from failed checks"""
        
        failed = [c for c in checks if not c.passed]
        
        if not failed:
            return ""
        
        return "; ".join(c.message for c in failed)
    
    def check_buy(self, quote: StockQuote, positions: List[Position] = None) -> RiskResult:
        """Check if can buy"""
        
        import asyncio
        return asyncio.run(self.analyze(quote, positions))
    
    def check_sell(self, quote: StockQuote, position: Position) -> RiskCheck:
        """Check if can sell"""
        
        checks = []
        
        limit_check = self._check_limit(quote)
        checks.append(limit_check)
        
        if position:
            t1_check = self._check_t1(quote.symbol, [position])
            checks.append(t1_check)
        
        return RiskCheck(
            passed=all(c.passed for c in checks),
            check_type="sell_check",
            message=self._get_block_reason(checks),
            details={c.check_type: c.passed for c in checks},
        )
    
    def calculate_position_size(
        self,
        quote: StockQuote,
        total_capital: float,
        risk_per_trade: float = 0.02,
    ) -> int:
        """Calculate position size based on risk"""
        
        max_position_value = total_capital * self.risk_config.max_position_pct
        risk_amount = total_capital * risk_per_trade
        
        shares = min(int(max_position_value / quote.price / 100), int(risk_amount / quote.price / 100)) * 100
        
        return max(shares, 100)
    
    def check_stop_loss(
        self,
        quote: StockQuote,
        position: Position,
    ) -> RiskCheck:
        """Check if stop loss is triggered"""
        
        unrealized_pct = position.unrealized_pct
        
        if unrealized_pct <= -self.risk_config.stop_loss_pct:
            return RiskCheck(
                passed=True,
                check_type="stop_loss",
                message=f"触发止损：亏损{abs(unrealized_pct)*100:.1f}%",
                details={
                    "unrealized_pct": unrealized_pct,
                    "stop_loss_pct": -self.risk_config.stop_loss_pct,
                },
            )
        
        if unrealized_pct >= self.risk_config.take_profit_pct:
            return RiskCheck(
                passed=True,
                check_type="take_profit",
                message=f"触发止盈：盈利{unrealized_pct*100:.1f}%",
                details={
                    "unrealized_pct": unrealized_pct,
                    "take_profit_pct": self.risk_config.take_profit_pct,
                },
            )
        
        return RiskCheck(
            passed=False,
            check_type="stop_loss",
            message="未触发止盈止损",
            details={"unrealized_pct": unrealized_pct},
        )
