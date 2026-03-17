"""Main entry point"""

import asyncio
import signal
import sys
from typing import List, Optional

from cn_ai_hedge_fund.config import settings
from cn_ai_hedge_fund.core.cache import cache_client
from cn_ai_hedge_fund.core.message_bus import message_bus
from cn_ai_hedge_fund.data_sources.factory import DataSourceFactory
from cn_ai_hedge_fund.graph.workflow import MultiAgentWorkflow
from cn_ai_hedge_fund.logger import logger


class AIHedgeFund:
    """Main application class"""
    
    def __init__(self):
        self.workflow: Optional[MultiAgentWorkflow] = None
        self.running = False
    
    async def initialize(self):
        """Initialize components"""
        
        logger.info("Initializing CN AI Hedge Fund...")
        
        await cache_client.connect()
        
        await message_bus.connect()
        
        DataSourceFactory.get_source()
        
        self.workflow = MultiAgentWorkflow()
        
        logger.info("Initialization completed")
    
    async def shutdown(self):
        """Shutdown components"""
        
        logger.info("Shutting down...")
        
        await DataSourceFactory.close_all()
        
        await cache_client.close()
        
        await message_bus.close()
        
        logger.info("Shutdown completed")
    
    async def analyze(self, symbols: List[str]) -> list:
        """Analyze stocks"""
        
        if not self.workflow:
            await self.initialize()
        
        result = await self.workflow.run(watchlist=symbols)
        
        return result.signals
    
    async def analyze_single(self, symbol: str) -> dict:
        """Analyze single stock"""
        
        if not self.workflow:
            await self.initialize()
        
        signal = await self.workflow.analyze_single(symbol)
        
        return {
            "symbol": signal.symbol,
            "action": signal.action,
            "price": signal.price,
            "confidence": signal.confidence,
            "reasoning": signal.reasoning,
            "target_price": signal.target_price,
            "stop_loss": signal.stop_loss,
        }


async def main():
    """Main function"""
    
    app = AIHedgeFund()
    
    def signal_handler(sig, frame):
        logger.info("Received shutdown signal")
        app.running = False
    
    signal.signal(signal.SIGINT, signal_handler)
    
    try:
        await app.initialize()
        
        symbols = ["600519", "000858", "601318", "000001", "600036"]
        
        logger.info(f"Analyzing symbols: {symbols}")
        
        signals = await app.analyze(symbols)
        
        print("\n" + "=" * 60)
        print("ANALYSIS RESULTS")
        print("=" * 60)
        
        if signals:
            for signal in signals:
                print(f"\n{signal.symbol}: {signal.action.upper()}")
                print(f"  Price: {signal.price}")
                print(f"  Confidence: {signal.confidence:.2%}")
                print(f"  Target: {signal.target_price}")
                print(f"  Stop Loss: {signal.stop_loss}")
                print(f"  Reason: {signal.reasoning[:100]}")
        else:
            print("\nNo trading signals generated")
        
        print("\n" + "=" * 60)
    
    except Exception as e:
        logger.error(f"Error: {e}")
        raise
    
    finally:
        await app.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
