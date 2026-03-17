"""Message bus with Kafka"""

import asyncio
import json
from typing import Any, AsyncGenerator, Dict, Optional

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from cn_ai_hedge_fund.config import settings
from cn_ai_hedge_fund.logger import logger


class MessageBus:
    """Kafka message bus"""
    
    TOPICS = {
        "market_data": "cn-hf-market-data",
        "signals": "cn-hf-signals",
        "orders": "cn-hf-orders",
        "executions": "cn-hf-executions",
        "alerts": "cn-hf-alerts",
    }
    
    def __init__(self):
        self.producer: Optional[AIOKafkaProducer] = None
        self.consumers: Dict[str, AIOKafkaConsumer] = {}
        self._running = False
    
    async def connect(self):
        """Connect to Kafka"""
        try:
            self.producer = AIOKafkaProducer(
                bootstrap_servers=",".join(settings.infrastructure.kafka.servers),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
            await self.producer.start()
            logger.info("Kafka producer connected successfully")
        except Exception as e:
            logger.warning(f"Kafka connection failed: {e}, message bus disabled")
            self.producer = None
    
    async def close(self):
        """Close connections"""
        if self.producer:
            await self.producer.stop()
        
        for consumer in self.consumers.values():
            await consumer.stop()
    
    async def publish(
        self,
        topic: str,
        value: Dict[str, Any],
        key: Optional[str] = None,
    ) -> bool:
        """Publish message to topic"""
        if not self.producer:
            return False
        
        try:
            await self.producer.send_and_wait(
                topic,
                value=value,
                key=key.encode("utf-8") if key else None,
            )
            return True
        except Exception as e:
            logger.error(f"Publish error: {e}")
            return False
    
    async def publish_signal(self, signal: Dict[str, Any]) -> bool:
        """Publish trading signal"""
        return await self.publish(self.TOPICS["signals"], signal, signal.get("symbol"))
    
    async def publish_order(self, order: Dict[str, Any]) -> bool:
        """Publish order"""
        return await self.publish(self.TOPICS["orders"], order, order.get("order_id"))
    
    async def publish_execution(self, execution: Dict[str, Any]) -> bool:
        """Publish execution result"""
        return await self.publish(self.TOPICS["executions"], execution, execution.get("order_id"))
    
    async def publish_alert(self, alert: Dict[str, Any]) -> bool:
        """Publish alert"""
        return await self.publish(self.TOPICS["alerts"], alert)
    
    async def subscribe(self, topic: str, group_id: str = "cn-hf-consumer") -> AIOKafkaConsumer:
        """Subscribe to topic"""
        if topic in self.consumers:
            return self.consumers[topic]
        
        consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=",".join(settings.infrastructure.kafka.servers),
            group_id=group_id,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            auto_offset_reset="latest",
        )
        
        await consumer.start()
        self.consumers[topic] = consumer
        return consumer
    
    async def consume_signals(self, group_id: str = "cn-hf-signal-consumer") -> AsyncGenerator[Dict, None]:
        """Consume trading signals"""
        consumer = await self.subscribe(self.TOPICS["signals"], group_id)
        
        async for msg in consumer:
            yield msg.value
    
    async def consume_orders(self, group_id: str = "cn-hf-order-consumer") -> AsyncGenerator[Dict, None]:
        """Consume orders"""
        consumer = await self.subscribe(self.TOPICS["orders"], group_id)
        
        async for msg in consumer:
            yield msg.value
    
    async def consume_alerts(self, group_id: str = "cn-hf-alert-consumer") -> AsyncGenerator[Dict, None]:
        """Consume alerts"""
        consumer = await self.subscribe(self.TOPICS["alerts"], group_id)
        
        async for msg in consumer:
            yield msg.value


message_bus = MessageBus()
