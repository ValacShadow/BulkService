from typing import Dict, List
import json
import asyncio
from fastapi import WebSocket
from datetime import datetime

class WebSocketManager:
    def __init__(self):
        self.active_connections: Dict[str, List[WebSocket]] = {}
        self.keep_alive_task = None
    
    async def connect(self, websocket: WebSocket, batch_id: str):
        await websocket.accept()
        if batch_id not in self.active_connections:
            self.active_connections[batch_id] = []
        self.active_connections[batch_id].append(websocket)
        
        # Start keep-alive if not running
        if not self.keep_alive_task:
            self.keep_alive_task = asyncio.create_task(self._keep_alive())
    
    def disconnect(self, websocket: WebSocket, batch_id: str):
        if batch_id in self.active_connections:
            try:
                self.active_connections[batch_id].remove(websocket)
                if not self.active_connections[batch_id]:
                    del self.active_connections[batch_id]
            except ValueError:
                pass
    
    async def broadcast(self, batch_id: str, data: dict):
        if batch_id in self.active_connections:
            disconnected = []
            message = json.dumps(data)
            
            for connection in self.active_connections[batch_id]:
                try:
                    await connection.send_text(message)
                except:
                    disconnected.append(connection)
            
            # Clean up disconnected clients
            for connection in disconnected:
                self.disconnect(connection, batch_id)
    
    async def _keep_alive(self):
        """Send periodic ping to keep connections alive"""
        while True:
            await asyncio.sleep(30)  # Every 30 seconds
            
            all_connections = []
            for connections in self.active_connections.values():
                all_connections.extend(connections)
            
            if not all_connections:
                continue
                
            ping_data = {"type": "ping", "timestamp": datetime.now().isoformat()}
            disconnected = []
            
            for connection in all_connections:
                try:
                    await connection.send_text(json.dumps(ping_data))
                except:
                    disconnected.append(connection)
            
            # Clean up disconnected
            for connection in disconnected:
                for batch_id, connections in self.active_connections.items():
                    if connection in connections:
                        self.disconnect(connection, batch_id)
                        break

manager = WebSocketManager()