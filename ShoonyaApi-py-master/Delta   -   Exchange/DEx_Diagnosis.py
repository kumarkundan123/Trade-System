import asyncio
import websockets
import json
import hashlib
import hmac
import time
import requests

# Test both environments
ENVIRONMENTS = {
    "Production": {
        "ws_url": "wss://socket.india.delta.exchange",
        "rest_url": "https://api.india.delta.exchange"
    },
    "Testnet": {
        # "ws_url": "wss://testnet-socket.delta.exchange",
        "ws_url" : "wss://demo-socket.delta.exchange",
        "rest_url": "https://cdn-ind.testnet.deltaex.org"
    }
}

# Your credentials - REPLACE WITH YOUR ACTUAL VALUES
API_KEY = "GBddZ31HwWPYvtaNVbroeA5gpyuPNx"  # Replace with your actual API key
API_SECRET = "dZG1Z80FLhdCmB7BGV7KG108JD1Acvet2imwEj9C9pzQrbvZ1fCYIr7QmpMN"  # Replace with your actual API secret

def generate_signature(secret, message):
    message = bytes(message, 'utf-8')
    secret = bytes(secret, 'utf-8')
    hash = hmac.new(secret, message, hashlib.sha256)
    return hash.hexdigest()

def validate_credentials():
    """Basic validation of API credentials"""
    print("=== CREDENTIAL VALIDATION ===")
    
    if not API_KEY or API_KEY == "GBddZ31HwWPYvtaNVbroeA5gpyuPNx":
        print("❌ API_KEY not set properly")
        return False
    
    if not API_SECRET or API_SECRET == "dZG1Z80FLhdCmB7BGV7KG108JD1Acvet2imwEj9C9pzQrbvZ1fCYIr7QmpMN":
        print("❌ API_SECRET not set properly") 
        return False
        
    print(f"✅ API_KEY length: {len(API_KEY)} characters")
    print(f"✅ API_SECRET length: {len(API_SECRET)} characters")
    print(f"✅ API_KEY preview: {API_KEY[:8]}...")
    
    # Check for common issues
    if ' ' in API_KEY or ' ' in API_SECRET:
        print("⚠️  WARNING: Spaces detected in credentials")
    
    if '\n' in API_KEY or '\n' in API_SECRET:
        print("⚠️  WARNING: Newlines detected in credentials")
        
    return True

async def test_websocket_auth(ws_url, env_name):
    """Test WebSocket authentication"""
    print(f"\n=== {env_name.upper()} WEBSOCKET TEST ===")
    print(f"URL: {ws_url}")
    
    try:
        # Test connection first
        print("🔄 Connecting to WebSocket...")
        async with websockets.connect(ws_url, ping_timeout=10, close_timeout=10) as ws:
            print("✅ WebSocket connection established")
            
            # Prepare authentication
            method = 'GET'
            timestamp = str(int(time.time()))
            path = '/live'
            signature_data = method + timestamp + path
            signature = generate_signature(API_SECRET, signature_data)
            
            print(f"📝 Timestamp: {timestamp}")
            print(f"📝 Signature data: '{signature_data}'")
            print(f"📝 Signature: {signature[:16]}...")
            
            auth_msg = {
                "type": "auth",
                "payload": {
                    "api-key": API_KEY,
                    "signature": signature,
                    "timestamp": timestamp
                }
            }
            
            print("🔄 Sending authentication message...")
            await ws.send(json.dumps(auth_msg))
            
            print("🔄 Waiting for response...")
            response = await asyncio.wait_for(ws.recv(), timeout=15)
            response_data = json.loads(response)
            
            print(f"📨 Response: {response}")
            
            if response_data.get("type") == "success":
                print(f"✅ {env_name} WebSocket authentication SUCCESS!")
                return True
            elif response_data.get("type") == "error":
                error_msg = response_data.get("message", "Unknown error")
                print(f"❌ {env_name} WebSocket authentication FAILED: {error_msg}")
                return False
            else:
                print(f"❓ {env_name} WebSocket unexpected response: {response_data}")
                return False
                
    except asyncio.TimeoutError:
        print(f"⏰ {env_name} WebSocket timeout")
        return False
    except websockets.exceptions.ConnectionClosed as e:
        print(f"🔌 {env_name} WebSocket connection closed: {e}")
        return False
    except Exception as e:
        print(f"💥 {env_name} WebSocket error: {type(e).__name__}: {e}")
        return False

def test_rest_auth(rest_url, env_name):
    """Test REST API authentication"""
    print(f"\n=== {env_name.upper()} REST API TEST ===")
    print(f"URL: {rest_url}")
    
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
            'User-Agent': 'python-diagnostic-client',
            'Content-Type': 'application/json'
        }
        
        print(f"🔄 Making request to: {url}")
        print(f"📝 Timestamp: {timestamp}")
        print(f"📝 Signature: {signature[:16]}...")
        
        response = requests.get(url, headers=headers, timeout=15)
        
        print(f"📨 Status Code: {response.status_code}")
        
        if response.status_code == 200:
            print(f"✅ {env_name} REST API authentication SUCCESS!")
            try:
                data = response.json()
                product_count = len(data.get('result', []))
                print(f"📊 Found {product_count} products")
                return True
            except:
                print("✅ Authentication successful but response parsing failed")
                return True
        else:
            print(f"❌ {env_name} REST API FAILED")
            try:
                error_data = response.json()
                print(f"📨 Error response: {error_data}")
            except:
                print(f"📨 Raw response: {response.text[:200]}...")
            return False
            
    except requests.exceptions.Timeout:
        print(f"⏰ {env_name} REST API timeout")
        return False
    except requests.exceptions.ConnectionError as e:
        print(f"🔌 {env_name} REST API connection error: {e}")
        return False
    except Exception as e:
        print(f"💥 {env_name} REST API error: {type(e).__name__}: {e}")
        return False

async def main():
    print("🔍 DELTA EXCHANGE API COMPREHENSIVE DIAGNOSTIC")
    print("=" * 60)
    
    # Step 1: Validate credentials
    if not validate_credentials():
        print("\n❌ CRITICAL: Fix your API credentials first!")
        print("\nInstructions:")
        print("1. Replace 'your_api_key_here' with your actual API key")
        print("2. Replace 'your_api_secret_here' with your actual API secret")
        print("3. Make sure there are no extra spaces or newlines")
        return
    
    # Step 2: Test both environments
    results = {}
    
    for env_name, config in ENVIRONMENTS.items():
        print(f"\n{'='*20} TESTING {env_name.upper()} {'='*20}")
        
        # Test REST API
        rest_result = test_rest_auth(config["rest_url"], env_name)
        
        # Test WebSocket
        ws_result = await test_websocket_auth(config["ws_url"], env_name)
        
        results[env_name] = {
            "rest": rest_result,
            "websocket": ws_result
        }
    
    # Step 3: Summary and recommendations
    print("\n" + "=" * 60)
    print("🎯 DIAGNOSTIC SUMMARY")
    print("=" * 60)
    
    working_envs = []
    
    for env_name, result in results.items():
        rest_status = "✅ OK" if result["rest"] else "❌ FAILED"
        ws_status = "✅ OK" if result["websocket"] else "❌ FAILED"
        
        print(f"{env_name:12} REST API:    {rest_status}")
        print(f"{env_name:12} WebSocket:   {ws_status}")
        
        if result["rest"] or result["websocket"]:
            working_envs.append(env_name)
        
        print()
    
    # Recommendations
    if working_envs:
        print("🎉 GOOD NEWS: Found working environment(s)!")
        for env in working_envs:
            config = ENVIRONMENTS[env]
            print(f"\n✅ USE {env.upper()} ENVIRONMENT:")
            print(f"   REST URL: {config['rest_url']}")
            print(f"   WebSocket URL: {config['ws_url']}")
    else:
        print("❌ PROBLEM: No working environments found!")
        print("\n🔧 TROUBLESHOOTING STEPS:")
        print("1. ✅ Verify API key is copied correctly (no spaces/newlines)")
        print("2. ✅ Check if API key is from the correct environment")
        print("3. ✅ Ensure API key is active and not expired")
        print("4. ✅ Verify API key has required permissions (Trading + Read)")
        print("5. ✅ Check if your IP address is whitelisted")
        print("6. ✅ Try generating a new API key")
        print("\n🌐 API Key Sources:")
        print("   Production: https://www.delta.exchange/app/account/api")
        print("   Testnet: https://testnet.delta.exchange/app/account/api")

if __name__ == "__main__":
    asyncio.run(main())
