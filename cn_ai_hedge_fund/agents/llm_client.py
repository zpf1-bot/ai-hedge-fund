"""LLM Client - 支持 MiniMax Anthropic 兼容接口"""

import json
import os
from typing import Any, Dict, List, Optional

import httpx

from cn_ai_hedge_fund.config import settings
from cn_ai_hedge_fund.core.exceptions import APIError
from cn_ai_hedge_fund.logger import logger


class LLMClient:
    """LLM client for multiple providers"""
    
    def __init__(
        self,
        provider: str = None,
        api_key: str = None,
        base_url: str = None,
        model: str = None,
        temperature: float = 0.7,
        max_tokens: int = 2000,
    ):
        self.provider = provider or settings.llm.provider
        self.api_key = api_key or settings.llm.api_key or os.getenv("LLM_API_KEY", "")
        self.base_url = base_url or settings.llm.base_url
        self.model = model or settings.llm.model
        self.temperature = temperature
        self.max_tokens = max_tokens
        
        self.client = httpx.AsyncClient(timeout=120.0)
    
    async def close(self):
        """Close client"""
        await self.client.aclose()
    
    async def chat(
        self,
        messages: List[Dict[str, str]],
        temperature: float = None,
        max_tokens: int = None,
    ) -> str:
        """Send chat completion request"""
        
        if self.provider == "minimax":
            return await self._chat_minimax_anthropic(messages, temperature, max_tokens)
        elif self.provider == "qwen":
            return await self._chat_qwen(messages, temperature, max_tokens)
        elif self.provider == "openai":
            return await self._chat_openai(messages, temperature, max_tokens)
        else:
            raise APIError(f"Unknown provider: {self.provider}")
    
    async def _chat_minimax_anthropic(
        self,
        messages: List[Dict[str, str]],
        temperature: float = None,
        max_tokens: int = None,
    ) -> str:
        """Chat with MiniMax using Anthropic compatible API"""
        
        url = "https://api.minimaxi.com/anthropic/v1/messages"
        
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "anthropic-version": "2023-06-01",
            "Content-Type": "application/json",
        }
        
        system_message = ""
        filtered_messages = []
        
        for msg in messages:
            if msg.get("role") == "system":
                system_message = msg.get("content", "")
            else:
                filtered_messages.append({
                    "role": msg["role"],
                    "content": [{"type": "text", "text": msg["content"]}]
                })
        
        if not filtered_messages:
            filtered_messages = [{"role": "user", "content": [{"type": "text", "text": "Hello"}]}]
        
        payload = {
            "model": "MiniMax-M2.5",
            "max_tokens": max_tokens or self.max_tokens,
            "temperature": temperature or self.temperature,
            "system": system_message,
            "messages": filtered_messages,
        }
        
        try:
            response = await self.client.post(url, headers=headers, json=payload)
            
            if response.status_code != 200:
                logger.error(f"MiniMax API error: {response.status_code} - {response.text}")
                raise APIError(f"API error: {response.status_code}", "minimax")
            
            data = response.json()
            
            if "content" in data:
                for block in data["content"]:
                    if block.get("type") == "text":
                        return block.get("text", "")
                    elif block.get("type") == "thinking":
                        thinking = block.get("thinking", "")
                        logger.debug(f"MiniMax thinking: {thinking[:200]}...")
            
            return ""
        
        except httpx.HTTPError as e:
            logger.error(f"MiniMax API error: {e}")
            raise APIError(str(e), "minimax")
    
    async def _chat_qwen(
        self,
        messages: List[Dict[str, str]],
        temperature: float = None,
        max_tokens: int = None,
    ) -> str:
        """Chat with Qwen"""
        url = f"{self.base_url}/qwen/{self.model}/chat/completions"
        
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }
        
        payload = {
            "messages": messages,
            "temperature": temperature or self.temperature,
            "max_tokens": max_tokens or self.max_tokens,
        }
        
        try:
            response = await self.client.post(url, headers=headers, json=payload)
            data = response.json()
            
            if "choices" in data and len(data["choices"]) > 0:
                return data["choices"][0]["message"]["content"]
            elif "error" in data:
                raise APIError(data["error"]["message"], "qwen")
            
            return ""
        
        except httpx.HTTPError as e:
            logger.error(f"Qwen API error: {e}")
            raise APIError(str(e), "qwen")
    
    async def _chat_openai(
        self,
        messages: List[Dict[str, str]],
        temperature: float = None,
        max_tokens: int = None,
    ) -> str:
        """Chat with OpenAI"""
        url = f"{self.base_url}/chat/completions"
        
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }
        
        payload = {
            "model": self.model,
            "messages": messages,
            "temperature": temperature or self.temperature,
            "max_tokens": max_tokens or self.max_tokens,
        }
        
        try:
            response = await self.client.post(url, headers=headers, json=payload)
            data = response.json()
            
            if "choices" in data and len(data["choices"]) > 0:
                return data["choices"][0]["message"]["content"]
            elif "error" in data:
                raise APIError(data["error"]["message"], "openai")
            
            return ""
        
        except httpx.HTTPError as e:
            logger.error(f"OpenAI API error: {e}")
            raise APIError(str(e), "openai")
    
    async def chat_with_json(
        self,
        messages: List[Dict[str, str]],
        temperature: float = None,
        max_tokens: int = None,
    ) -> Dict[str, Any]:
        """Chat and parse JSON response"""
        response = await self.chat(messages, temperature, max_tokens)
        
        try:
            json_str = response.strip()
            if json_str.startswith("```json"):
                json_str = json_str[7:]
            if json_str.startswith("```"):
                json_str = json_str[3:]
            if json_str.endswith("```"):
                json_str = json_str[:-3]
            
            return json.loads(json_str.strip())
        except json.JSONDecodeError as e:
            logger.error(f"Failed to parse JSON: {e}, response: {response}")
            return {}


llm_client = LLMClient()
