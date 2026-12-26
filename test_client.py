#!/usr/bin/env python3

import asyncio
import json
import sys

async def test_client():
    # Try to connect to the Unix socket
    try:
        import websockets
    except ImportError:
        print("Error: websockets package not installed")
        sys.exit(1)
    
    uri = "ws://localhost:8080"
    
    # Try Unix socket first
    try:
        async with websockets.connect(
            uri,
            extra_headers={
                "X-Platform-Id": "test-platform"
            }
        ) as websocket:
            # Send currency.list request
            request = {
                "api_version": "1.0",
                "action": "currency.list",
                "data": {},
                "id": "test-1"
            }
            
            await websocket.send(json.dumps(request))
            print(f"Sent request: {request}")
            
            # Wait for response
            response = await websocket.recv()
            print(f"Received response: {response}")
            
    except Exception as e:
        print(f"Error: {e}")

if __name__ == "__main__":
    asyncio.run(test_client())