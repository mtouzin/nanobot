"""Signal channel implementation using signal-cli-rest-api."""

from __future__ import annotations

import asyncio
import json
import websockets
from loguru import logger
from typing import Any

from nanobot.bus.events import InboundMessage, OutboundMessage
from nanobot.bus.queue import MessageBus
from nanobot.channels.base import BaseChannel
from nanobot.config.schema import SignalConfig


class SignalChannel(BaseChannel):
    """
    Signal channel implementation using signal-cli-rest-api.
    """

    name: str = "signal"

    def __init__(self, config: SignalConfig, bus: MessageBus):
        """
        Initialize the Signal channel.
        
        Args:
            config: Signal channel configuration.
            bus: The message bus for communication.
        """
        super().__init__(config, bus)
        self.api_url = config.api_url.rstrip("/")
        self.phone_number = config.phone_number
        # Replace http:// with ws:// for WebSocket URL
        self.ws_url = f"ws://{self.api_url.split('://')[1]}/v1/receive/{self.phone_number}"
        self.websocket = None

    async def start(self) -> None:
        """
        Start the Signal channel and begin listening for messages.
        """
        if self._running:
            logger.warning("Signal channel is already running")
            return

        self._running = True
        logger.info("Starting Signal channel...")

        # Connect to WebSocket
        while self._running:
            try:
                async with websockets.connect(self.ws_url) as ws:
                    self.websocket = ws
                    logger.info("Connected to Signal WebSocket")
                    
                    # Send ping to keep connection alive
                    ping_task = asyncio.create_task(self._ping_loop())
                    
                    # Listen for messages
                    async for message in ws:
                        await self._handle_websocket_message(message)
                    
                    # Cleanup
                    ping_task.cancel()
                    await ping_task
                    
            except websockets.exceptions.ConnectionClosed:
                if self._running:
                    logger.warning("WebSocket connection closed, reconnecting...")
                    await asyncio.sleep(5)
            except Exception as e:
                logger.error(f"WebSocket error: {e}")
                if self._running:
                    await asyncio.sleep(5)

    async def stop(self) -> None:
        """
        Stop the Signal channel and clean up resources.
        """
        if not self._running:
            return

        self._running = False
        logger.info("Stopping Signal channel...")

        if self.websocket:
            await self.websocket.close()

    async def send(self, msg: OutboundMessage) -> None:
        """
        Send a message through the Signal channel.
        
        Args:
            msg: The message to send.
        """
        if not self._running:
            logger.warning("Cannot send message: Signal channel is not running")
            return

        url = f"{self.api_url}/v2/send"
        payload = {
            "message": msg.content,
            "number": self.phone_number,
            "recipients": [msg.chat_id]
        }

        try:
            # Use httpx for async HTTP requests
            import httpx
            async with httpx.AsyncClient() as client:
                response = await client.post(url, json=payload)
                
                if response.status_code == 200:
                    logger.debug(f"Message sent to {msg.chat_id}: {msg.content}")
                else:
                    logger.error(f"Failed to send message: {response.status_code} - {response.text}")
        
        except ImportError:
            logger.error("httpx library is required for async HTTP requests. Install with: pip install httpx")
        except Exception as e:
            logger.error(f"Error sending message: {e}")

    async def _ping_loop(self) -> None:
        """
        Send periodic pings to keep the WebSocket connection alive.
        """
        while self._running and self.websocket:
            try:
                await self.websocket.send("ping")
                await asyncio.sleep(30)
            except:
                break

    async def _handle_websocket_message(self, message: str) -> None:
        """
        Handle an incoming WebSocket message.
        
        Args:
            message: The raw WebSocket message.
        """
        try:
            data = json.loads(message)
            
            # Ignore empty messages (keepalive pings)
            if not data or (len(data) == 1 and "timestamp" in data):
                return
            
            # Check if the message is a signal message
            if "envelope" in data:
                env = data["envelope"]
                
                # Ignore receipts
                if env.get("type") == "RECEIPT":
                    return
                
                # Extract sender and message
                sender = env.get("source")
                chat_id = sender  # For Signal, chat_id is the sender's phone number
                
                if "dataMessage" in env:
                    data_message = env["dataMessage"]
                    text = data_message.get("message", "")
                    
                    if sender and text:
                        logger.debug(f"Received message from {sender}: {text}")
                        await self._handle_message(
                            sender_id=sender,
                            chat_id=chat_id,
                            content=text,
                            media=None,
                            metadata={"source": "signal"}
                        )

        except json.JSONDecodeError:
            logger.warning(f"Invalid JSON message: {message}")
        except Exception as e:
            logger.error(f"Error processing message: {e}")


