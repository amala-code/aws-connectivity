
from fastapi import FastAPI, HTTPException, UploadFile, File, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from typing import Dict, Any, Optional, Set
import boto3
import time
import json
import asyncio
from decimal import Decimal
from conf import AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ─────────────────────────────────────────────
# AWS Clients
# ─────────────────────────────────────────────

dynamodb = boto3.resource(
    "dynamodb", region_name="us-east-1",
    aws_access_key_id=AWS_ACCESS_KEY_ID,
    aws_secret_access_key=AWS_SECRET_ACCESS_KEY
)
dynamodb_client = boto3.client(
    "dynamodb", region_name="us-east-1",
    aws_access_key_id=AWS_ACCESS_KEY_ID,
    aws_secret_access_key=AWS_SECRET_ACCESS_KEY
)
streams_client = boto3.client(
    "dynamodbstreams", region_name="us-east-1",
    aws_access_key_id=AWS_ACCESS_KEY_ID,
    aws_secret_access_key=AWS_SECRET_ACCESS_KEY
)

TABLE_NAME = "excelfastDB"
table = dynamodb.Table(TABLE_NAME)


# ─────────────────────────────────────────────
# WebSocket Connection Manager
# ─────────────────────────────────────────────

class ConnectionManager:
    def __init__(self):
        # device_id → set of active WebSocket clients
        self.connections: Dict[str, Set[WebSocket]] = {}

    async def connect(self, device_id: str, ws: WebSocket):
        await ws.accept()
        self.connections.setdefault(device_id, set()).add(ws)
        print(f"[WS] +1 client for '{device_id}' | total={len(self.connections[device_id])}")

    def disconnect(self, device_id: str, ws: WebSocket):
        if device_id in self.connections:
            self.connections[device_id].discard(ws)
            if not self.connections[device_id]:
                del self.connections[device_id]
        print(f"[WS] -1 client from '{device_id}'")

    async def broadcast(self, device_id: str, payload: dict):
        """Push payload to every client watching this device."""
        clients = self.connections.get(device_id, set()).copy()
        dead = set()
        msg = json.dumps(payload)
        for ws in clients:
            try:
                await ws.send_text(msg)
            except Exception:
                dead.add(ws)
        for ws in dead:
            self.disconnect(device_id, ws)

    def has_subscribers(self, device_id: str) -> bool:
        return bool(self.connections.get(device_id))


manager = ConnectionManager()


# ─────────────────────────────────────────────
# DynamoDB Streams Background Listener
# ─────────────────────────────────────────────

def _parse_dynamo_value(v: dict) -> Any:
    if "S" in v:    return v["S"]
    if "N" in v:    return float(v["N"])
    if "BOOL" in v: return v["BOOL"]
    if "NULL" in v: return None
    if "L" in v:    return [_parse_dynamo_value(i) for i in v["L"]]
    if "M" in v:    return {k: _parse_dynamo_value(val) for k, val in v["M"].items()}
    return v

def _parse_new_image(image: dict) -> dict:
    return {k: _parse_dynamo_value(v) for k, v in image.items()}

def _get_stream_arn() -> Optional[str]:
    try:
        resp = dynamodb_client.describe_table(TableName=TABLE_NAME)
        arn = resp["Table"].get("LatestStreamArn")
        if not arn:
            print("[STREAM] ⚠️  Streams NOT enabled! Go to AWS Console → DynamoDB → excelfastDB → Exports and Streams → Enable with NEW_IMAGE view.")
        return arn
    except Exception as e:
        print(f"[STREAM] describe_table failed: {e}")
        return None


async def dynamodb_stream_listener():
    """
    Runs forever in the background.
    Reads DynamoDB Streams (the table's change log) — NOT the table itself.
    When Arduino writes a new temperature reading → Stream fires → we broadcast via WebSocket.
    Zero polling of the main table.
    """
    print("[STREAM] Listener starting...")
    stream_arn = None
    shard_iterators: Dict[str, Optional[str]] = {}

    while True:
        try:
            if not stream_arn:
                stream_arn = _get_stream_arn()
                if not stream_arn:
                    await asyncio.sleep(10)
                    continue

            # Refresh shard list (new shards can appear)
            desc = streams_client.describe_stream(StreamArn=stream_arn)
            shards = desc["StreamDescription"]["Shards"]

            for shard in shards:
                sid = shard["ShardId"]
                if sid not in shard_iterators:
                    it = streams_client.get_shard_iterator(
                        StreamArn=stream_arn,
                        ShardId=sid,
                        ShardIteratorType="LATEST"   # only future changes
                    )
                    shard_iterators[sid] = it["ShardIterator"]

                iterator = shard_iterators.get(sid)
                if not iterator:
                    continue

                records_resp = streams_client.get_records(ShardIterator=iterator, Limit=100)
                shard_iterators[sid] = records_resp.get("NextShardIterator")  # may be None on closed shard

                for record in records_resp.get("Records", []):
                    if record.get("eventName") not in ("INSERT", "MODIFY"):
                        continue
                    new_image = record.get("dynamodb", {}).get("NewImage")
                    if not new_image:
                        continue

                    parsed = _parse_new_image(new_image)
                    device_id = parsed.get("deviceId")
                    if device_id and manager.has_subscribers(device_id):
                        await manager.broadcast(device_id, {
                            "event": record["eventName"],
                            "data": parsed
                        })

        except Exception as e:
            print(f"[STREAM] Error: {e} — resetting in 5s")
            shard_iterators = {}
            stream_arn = None
            await asyncio.sleep(5)
            continue

        await asyncio.sleep(1)   # DynamoDB Streams latency is ~1s anyway


@app.on_event("startup")
async def startup():
    asyncio.create_task(dynamodb_stream_listener())
    print("[STARTUP] Stream listener task created.")


# ─────────────────────────────────────────────
# WebSocket Endpoint  ← React connects here
# ─────────────────────────────────────────────

@app.websocket("/ws/device/{device_id}")
async def ws_device(ws: WebSocket, device_id: str):
    """
    React usage (useDeviceStream.js handles this automatically):

        const ws = new WebSocket(`ws://localhost:8000/ws/device/${deviceId}`);
        ws.onmessage = (e) => {
            const { event, data } = JSON.parse(e.data);
            if (event !== "ping") setDeviceData(data);
        };

    Messages from server:
        { event: "INITIAL", data: {...} }   ← sent immediately on connect
        { event: "INSERT",  data: {...} }   ← new record from Arduino
        { event: "MODIFY",  data: {...} }   ← field update
        { event: "ping" }                   ← keepalive (ignore)
    """
    await manager.connect(device_id, ws)
    try:
        # Send current state immediately so UI doesn't wait for next write
        latest = _fetch_latest(device_id)
        if latest:
            await ws.send_text(json.dumps({"event": "INITIAL", "data": latest}))

        # Keep the socket open; handle client pings
        while True:
            try:
                msg = await asyncio.wait_for(ws.receive_text(), timeout=25)
                if msg == "ping":
                    await ws.send_text("pong")
            except asyncio.TimeoutError:
                await ws.send_text(json.dumps({"event": "ping"}))

    except WebSocketDisconnect:
        manager.disconnect(device_id, ws)


# ─────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────

def decimal_to_float(obj):
    if isinstance(obj, list):   return [decimal_to_float(i) for i in obj]
    if isinstance(obj, dict):   return {k: decimal_to_float(v) for k, v in obj.items()}
    if isinstance(obj, Decimal): return float(obj)
    return obj

def _fetch_latest(device_id: str) -> Optional[dict]:
    resp = table.query(
        KeyConditionExpression="deviceId = :d",
        ExpressionAttributeValues={":d": device_id},
        ScanIndexForward=False, Limit=1
    )
    items = resp.get("Items", [])
    return decimal_to_float(items[0]) if items else None


# ─────────────────────────────────────────────
# Existing REST Endpoints (unchanged)
# ─────────────────────────────────────────────

@app.get("/device/{device_id}")
async def get_device_data(device_id: str):
    try:
        resp = table.query(
            KeyConditionExpression="deviceId = :d",
            ExpressionAttributeValues={":d": device_id},
            ScanIndexForward=False
        )
        return decimal_to_float(resp.get("Items", []))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/device/{device_id}/data")
async def post_device_data(device_id: str, request_data: Dict[str, Any]):
    try:
        item = request_data.copy()
        if 'deviceId' not in item:  item['deviceId']  = {'S': device_id}
        if 'timestamp' not in item: item['timestamp'] = {'S': time.strftime('%Y-%m-%dT%H:%M:%S.%fZ')}

        regular_item = {}
        for k, v in item.items():
            if isinstance(v, dict):
                if 'S' in v:   regular_item[k] = v['S']
                elif 'N' in v: regular_item[k] = Decimal(v['N'])
                elif 'B' in v: regular_item[k] = v['B']
                else:          regular_item[k] = v
            else:
                regular_item[k] = v

        table.put_item(Item=regular_item)
        return {"message": "Data posted successfully!"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to post data: {str(e)}")


@app.patch("/device/{device_id}/update")
async def update_device_field(device_id: str, request_data: Dict[str, Any]):
    try:
        resp = table.query(
            KeyConditionExpression="deviceId = :d",
            ExpressionAttributeValues={":d": device_id},
            ScanIndexForward=False, Limit=1
        )
        items = resp.get("Items", [])
        if not items:
            raise HTTPException(status_code=404, detail="Device not found")

        updates = {}
        for k, v in request_data.items():
            if k in ('deviceId', 'timestamp'): continue
            if isinstance(v, dict):
                if 'S' in v:   updates[k] = v['S']
                elif 'N' in v: updates[k] = Decimal(v['N'])
                elif 'B' in v: updates[k] = v['B']
            else:
                updates[k] = v

        if not updates:
            raise HTTPException(status_code=400, detail="No valid fields to update")

        table.update_item(
            Key={'deviceId': items[0]['deviceId'], 'timestamp': items[0]['timestamp']},
            UpdateExpression="SET " + ", ".join(f"{k} = :{k}" for k in updates),
            ExpressionAttributeValues={f":{k}": v for k, v in updates.items()}
        )
        return {"message": f"Fields {list(updates.keys())} updated successfully!"}
    except HTTPException: raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to update: {str(e)}")


@app.delete("/device/{device_id}")
async def delete_device_data(device_id: str, timestamp: Optional[str] = None):
    try:
        if timestamp:
            table.delete_item(Key={'deviceId': device_id, 'timestamp': timestamp})
            return {"message": f"Deleted timestamp {timestamp}"}
        resp = table.query(
            KeyConditionExpression="deviceId = :d",
            ExpressionAttributeValues={":d": device_id}
        )
        items = resp.get("Items", [])
        if not items:
            raise HTTPException(status_code=404, detail="No items found")
        with table.batch_writer() as batch:
            for item in items:
                batch.delete_item(Key={'deviceId': item['deviceId'], 'timestamp': item['timestamp']})
        return {"message": f"Deleted {len(items)} items"}
    except HTTPException: raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to delete: {str(e)}")


@app.post("/device/{device_id}/command")
async def send_command(device_id: str, command: str):
    try:
        resp = table.query(
            KeyConditionExpression="deviceId = :d",
            ExpressionAttributeValues={":d": device_id},
            ScanIndexForward=False, Limit=1
        )
        items = resp.get("Items", [])
        if items:
            table.update_item(
                Key={'deviceId': items[0]['deviceId'], 'timestamp': items[0]['timestamp']},
                UpdateExpression="SET Command = :cmd",
                ExpressionAttributeValues={":cmd": command}
            )
        else:
            table.put_item(Item={
                "deviceId": device_id,
                "timestamp": time.strftime('%Y-%m-%dT%H:%M:%S.%fZ'),
                "Command": command,
                "TTL": int(time.time()) + 86400
            })
        return {"message": "Command sent!"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/device/{device_id}/gcode")
async def upload_gcode(device_id: str, file: UploadFile = File(...)):
    try:
        await file.read()
        gcode_path = f"s3://my-bucket/gcode/{device_id}/{file.filename}"
        resp = table.query(
            KeyConditionExpression="deviceId = :d",
            ExpressionAttributeValues={":d": device_id},
            ScanIndexForward=False, Limit=1
        )
        items = resp.get("Items", [])
        if items:
            table.update_item(
                Key={'deviceId': items[0]['deviceId'], 'timestamp': items[0]['timestamp']},
                UpdateExpression="SET GCodeFile = :gcode",
                ExpressionAttributeValues={":gcode": gcode_path}
            )
        else:
            table.put_item(Item={
                "deviceId": device_id,
                "timestamp": time.strftime('%Y-%m-%dT%H:%M:%S.%fZ'),
                "GCodeFile": gcode_path,
                "TTL": int(time.time()) + 86400
            })
        return {"message": f"G-code uploaded! Path: {gcode_path}"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/")
async def root():
    return {"message": "Arduino Device Controller API is running!"}


@app.get("/devices")
async def get_all_devices():
    try:
        resp = table.scan()
        items = resp.get("Items", [])
        device_ids = list(set(
            item.get("deviceId", "") for item in items
            if item.get("deviceId") and not item["deviceId"].endswith(('_commands', '_gcode'))
        ))
        return {"devices": device_ids, "total": len(device_ids)}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)