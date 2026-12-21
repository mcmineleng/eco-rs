#!/usr/bin/env python3

import asyncio
import websockets
import json
import uuid

async def test_server():
    # Test TCP connection
    uri = "ws://127.0.0.1:8080"
    
    try:
        # Create WebSocket connection with authentication header
        async with websockets.connect(
            uri,
            extra_headers={
                "Authorization": "Bearer super-secret-token-123"
            }
        ) as websocket:
            
            # Send currency.list request
            request = {
                "api_version": "2.0",
                "action": "currency.list",
                "data": {},
                "id": str(uuid.uuid4())
            }
            
            await websocket.send(json.dumps(request))
            print(f"Sent request: {request}")
            
            # Wait for response
            response = await websocket.recv()
            print(f"Received response: {response}")
            
    except Exception as e:
        print(f"Error: {e}")

if __name__ == "__main__":
    asyncio.get_event_loop().run_until_complete(test_server())