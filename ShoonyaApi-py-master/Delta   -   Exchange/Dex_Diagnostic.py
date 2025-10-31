import asyncio
import websockets
import json
import hashlib
import hmac
import time
import requests

# Test both environments
PRODUCTION_WS = "wss://socket.india.delta.exchange"
TESTNET_WS = "wss://testnet-socket.delta.exchange"
PRODUCTION_REST = "https://api.india.delta.exchange"
TESTNET_REST = "https://cdn-ind.testnet.deltaex.org"

# Your credentials
API_KEY = "tBFfPFlPWCHuHHAeM0NcBwKN6RsL6T"
API_SECRET = "7gKtHTf7vQRXdsoOHh0LkYKxijFqwQgtrejBegF1Exz1HNcrNqL2nf2Uh0ze"

def generate_signature(secret, message):
    message = bytes(message, 'utf-8')
    secret = bytes(secret, 'utf-8')
    hash = hmac.new(secret, message, hashlib.sha256)
    return hash.hexdigest()

async def test_websocket_auth(ws_url, env_name):
    print(f"\n=== Testing {env_name} WebSocket ===")
    print(f"WebSocket URL: {ws_url}")
    print(f"API Key: {API_KEY[:10]}...")
    
    try:
        async with websockets.connect(ws_url) as ws:
            method = 'GET'
            timestamp = str(int(time.time()))
            path = '/live'
            signature_data = method + timestamp + path
            signature = generate_signature(API_SECRET, signature_data)
            
            print(f"Timestamp: {timestamp}")
            print(f"Signature data: {signature_data}")
            print(f"Signature: {signature[:20]}...")
            
            auth_msg = {
                "type": "auth",
                "payload": {
                    "api-key": API_KEY,
                    "signature": signature,
                    "timestamp": timestamp
                }
            }
            
            await ws.send(json.dumps(auth_msg))
            response = await asyncio.wait_for(ws.recv(), timeout=10)
            print(f"Auth response: {response}")
            
            response_data = json.loads(response)
            if response_data.get("type") == "success":
                print(f"✅ {env_name} WebSocket authentication successful!")
                return True
            else:
                print(f"❌ {env_name} WebSocket authentication failed!")
                return False
                
    except Exception as e:
        print(f"❌ {env_name} WebSocket connection error: {e}")
        return False

def test_rest_auth(rest_url, env_name):
    print(f"\n=== Testing {env_name} REST API ===")
    print(f"REST URL: {rest_url}")
    
    try:
        method = 'GET'
        timestamp = str(int(time.time()))
        path = '/v2/products'
        url = f'{rest_url}{path}'
        query_string = ''
        payload = ''
        signature_data = method + timestamp + path + query_string + payload
        signature = generate_signature(API_SECRET, signature_data)
        
        headers = {
            'api-key': API_KEY,
            'timestamp': timestamp,
            'signature': signature,
            'User-Agent': 'python-rest-client',
            'Content-Type': 'application/json'
        }
        
        print(f"Making request to: {url}")
        response = requests.get(url, headers=headers, timeout=10)
        
        if response.status_code == 200:
            print(f"✅ {env_name} REST API authentication successful!")
            data = response.json()
            print(f"Found {len(data.get('result', []))} products")
            return True
        else:
            print(f"❌ {env_name} REST API failed: {response.status_code}")
            print(f"Response: {response.text}")
            return False
            
    except Exception as e:
        print(f"❌ {env_name} REST API error: {e}")
        return False

async def main():
    print("Delta Exchange API Diagnostic Tool")
    print("=" * 50)
    
    # Test REST APIs first
    prod_rest_ok = test_rest_auth(PRODUCTION_REST, "Production")
    testnet_rest_ok = test_rest_auth(TESTNET_REST, "Testnet")
    
    # Test WebSocket APIs
    prod_ws_ok = await test_websocket_auth(PRODUCTION_WS, "Production")
    testnet_ws_ok = await test_websocket_auth(TESTNET_WS, "Testnet")
    
    print("\n" + "=" * 50)
    print("DIAGNOSTIC SUMMARY:")
    print("=" * 50)
    print(f"Production REST:    {'✅ OK' if prod_rest_ok else '❌ FAILED'}")
    print(f"Production WebSocket: {'✅ OK' if prod_ws_ok else '❌ FAILED'}")
    print(f"Testnet REST:       {'✅ OK' if testnet_rest_ok else '❌ FAILED'}")
    print(f"Testnet WebSocket:  {'✅ OK' if testnet_ws_ok else '❌ FAILED'}")
    
    if prod_rest_ok or prod_ws_ok:
        print("\n🎯 RECOMMENDATION: Use PRODUCTION environment")
        print("REST URL: https://api.india.delta.exchange")
        print("WebSocket URL: wss://socket.india.delta.exchange")
    elif testnet_rest_ok or testnet_ws_ok:
        print("\n🎯 RECOMMENDATION: Use TESTNET environment")
        print("REST URL: https://cdn-ind.testnet.deltaex.org")
        print("WebSocket URL: wss://testnet-socket.delta.exchange")
    else:
        print("\n❌ ISSUE: API key not working in either environment")
        print("\nTROUBLESHOOTING STEPS:")
        print("1. Verify API key is copied correctly (no extra spaces)")
        print("2. Check if API key is active and not expired")
        print("3. Ensure API key has required permissions")
        print("4. Verify IP is whitelisted for the API key")
        print("5. Try generating a new API key")

if __name__ == "__main__":
    asyncio.run(main())
