import os, json, asyncio, websockets
url = os.environ["ETH_WS_URL"]
async def go():
    async with websockets.connect(url, ping_interval=20) as ws:
        await ws.send(json.dumps({"id":1,"jsonrpc":"2.0","method":"eth_blockNumber","params":[]}))
        print(await ws.recv())
asyncio.run(go())
