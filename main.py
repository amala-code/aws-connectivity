# from fastapi import FastAPI, HTTPException, UploadFile, File
# from fastapi.middleware.cors import CORSMiddleware
# import boto3
# import os
# import time
# from conf import AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY

# app = FastAPI()

# # Allow React frontend to communicate
# app.add_middleware(
#     CORSMiddleware,
#     allow_origins=["*"],  # You can restrict to your frontend URL
#     allow_methods=["*"],
#     allow_headers=["*"],
# )

# # DynamoDB client
# dynamodb = boto3.resource(
#     "dynamodb",
#     region_name="us-east-1",
#     aws_access_key_id=AWS_ACCESS_KEY_ID,
#     aws_secret_access_key=AWS_SECRET_ACCESS_KEY
# )

# TABLE_NAME = "excelfastDB"
# table = dynamodb.Table(TABLE_NAME)

# # Fetch device data
# @app.get("/device/{device_id}")
# async def get_device_data(device_id: str):
#     try:
#         response = table.query(
#             KeyConditionExpression="deviceId = :d",
#             ExpressionAttributeValues={":d": device_id},
#             ScanIndexForward=False
#         )
#         return response.get("Items", [])
#     except Exception as e:
#         raise HTTPException(status_code=500, detail=str(e))

# # Send command
# @app.post("/device/{device_id}/command")
# async def send_command(device_id: str, command: str):
#     try:
#         table.put_item(
#             Item={
#                 "deviceId": f"{device_id}_commands",
#                 "timestamp": int(time.time() * 1000),
#                 "command": command,
#                 "status": "pending",
#                 "type": "command"
#             }
#         )
#         return {"message": "Command sent!"}
#     except Exception as e:
#         raise HTTPException(status_code=500, detail=str(e))

# # Upload G-code file
# @app.post("/device/{device_id}/gcode")
# async def upload_gcode(device_id: str, file: UploadFile = File(...)):
#     try:
#         content = await file.read()
#         chunk_size = 10000  # adjust based on DynamoDB limits
#         chunks = [content[i:i+chunk_size].decode() for i in range(0, len(content), chunk_size)]
        
#         for i, chunk in enumerate(chunks):
#             table.put_item(
#                 Item={
#                     "deviceId": f"{device_id}_gcode",
#                     "timestamp": int(time.time() * 1000) + i,
#                     "chunk_index": i,
#                     "total_chunks": len(chunks),
#                     "data": chunk,
#                     "filename": file.filename,
#                     "type": "gcode",
#                     "status": "pending"
#                 }
#             )
#         return {"message": f"G-code uploaded in {len(chunks)} chunks!"}
#     except Exception as e:
#         raise HTTPException(status_code=500, detail=str(e))


# if __name__ == "__main__":
#     import uvicorn
#     uvicorn.run("main:app", host="0.0.0.0", port=8000,reload=True)

from fastapi import FastAPI, HTTPException, UploadFile, File
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Dict, Any, Optional
import boto3
import os
import time
import json
from decimal import Decimal
from conf import AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY

app = FastAPI()

# Allow React frontend to communicate
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # You can restrict to your frontend URL
    allow_methods=["*"],
    allow_headers=["*"],
)

# DynamoDB client
dynamodb = boto3.resource(
    "dynamodb",
    region_name="us-east-1",
    aws_access_key_id=AWS_ACCESS_KEY_ID,
    aws_secret_access_key=AWS_SECRET_ACCESS_KEY
)

TABLE_NAME = "excelfastDB"
table = dynamodb.Table(TABLE_NAME)

# Pydantic models for request bodies
class UpdateFieldRequest(BaseModel):
    field_updates: Dict[str, Any]

class NewDataRequest(BaseModel):
    data: Dict[str, Any]

# Helper function to convert Decimal to float for JSON serialization
def decimal_to_float(obj):
    if isinstance(obj, list):
        return [decimal_to_float(item) for item in obj]
    elif isinstance(obj, dict):
        return {key: decimal_to_float(value) for key, value in obj.items()}
    elif isinstance(obj, Decimal):
        return float(obj)
    else:
        return obj

# Helper function to convert DynamoDB item format
def convert_dynamodb_item(item):
    """Convert DynamoDB format to regular format"""
    converted = {}
    for key, value in item.items():
        if isinstance(value, dict):
            if 'S' in value:
                converted[key] = value['S']
            elif 'N' in value:
                converted[key] = float(value['N'])
            elif 'B' in value:
                converted[key] = value['B']
            else:
                converted[key] = value
        else:
            converted[key] = value
    return converted

# Fetch device data
@app.get("/device/{device_id}")
async def get_device_data(device_id: str):
    try:
        response = table.query(
            KeyConditionExpression="deviceId = :d",
            ExpressionAttributeValues={":d": device_id},
            ScanIndexForward=False  # Get latest first
        )
        items = response.get("Items", [])
        
        # Convert Decimal to float for JSON serialization
        items = decimal_to_float(items)
        
        return items
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

# Post new data entry
@app.post("/device/{device_id}/data")
async def post_device_data(device_id: str, request_data: Dict[str, Any]):
    try:
        # The frontend already sends DynamoDB format, so we can use it directly
        item = request_data.copy()
        
        # Ensure deviceId and timestamp are set
        if 'deviceId' not in item:
            item['deviceId'] = {'S': device_id}
        if 'timestamp' not in item:
            item['timestamp'] = {'S': time.strftime('%Y-%m-%dT%H:%M:%S.%fZ')}
        
        # Convert DynamoDB format to regular format for put_item
        regular_item = {}
        for key, value in item.items():
            if isinstance(value, dict):
                if 'S' in value:
                    regular_item[key] = value['S']
                elif 'N' in value:
                    regular_item[key] = Decimal(value['N'])
                elif 'B' in value:
                    regular_item[key] = value['B']
                else:
                    regular_item[key] = value
            else:
                regular_item[key] = value
        
        table.put_item(Item=regular_item)
        
        return {"message": "Data posted successfully!"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to post data: {str(e)}")

# Update specific field
@app.patch("/device/{device_id}/update")
async def update_device_field(device_id: str, request_data: Dict[str, Any]):
    try:
        # Get the latest item first to update it
        response = table.query(
            KeyConditionExpression="deviceId = :d",
            ExpressionAttributeValues={":d": device_id},
            ScanIndexForward=False,
            Limit=1
        )
        
        items = response.get("Items", [])
        if not items:
            raise HTTPException(status_code=404, detail="Device not found")
        
        latest_item = items[0]
        
        # Convert the request data from DynamoDB format to regular format
        updates = {}
        for key, value in request_data.items():
            if key in ['deviceId', 'timestamp']:  # Skip key fields
                continue
                
            if isinstance(value, dict):
                if 'S' in value:
                    updates[key] = value['S']
                elif 'N' in value:
                    updates[key] = Decimal(value['N'])
                elif 'B' in value:
                    updates[key] = value['B']
            else:
                updates[key] = value
        
        # Build update expression
        update_expression_parts = []
        expression_attribute_values = {}
        
        for key, value in updates.items():
            update_expression_parts.append(f"{key} = :{key}")
            expression_attribute_values[f":{key}"] = value
        
        if not update_expression_parts:
            raise HTTPException(status_code=400, detail="No valid fields to update")
        
        update_expression = "SET " + ", ".join(update_expression_parts)
        
        # Update the item
        table.update_item(
            Key={
                'deviceId': latest_item['deviceId'],
                'timestamp': latest_item['timestamp']
            },
            UpdateExpression=update_expression,
            ExpressionAttributeValues=expression_attribute_values
        )
        
        return {"message": f"Fields {list(updates.keys())} updated successfully!"}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to update: {str(e)}")

# Delete device data
@app.delete("/device/{device_id}")
async def delete_device_data(device_id: str, timestamp: Optional[str] = None):
    try:
        if timestamp:
            # Delete specific item
            table.delete_item(
                Key={
                    'deviceId': device_id,
                    'timestamp': timestamp
                }
            )
            return {"message": f"Item with timestamp {timestamp} deleted successfully!"}
        else:
            # Delete all items for this device
            response = table.query(
                KeyConditionExpression="deviceId = :d",
                ExpressionAttributeValues={":d": device_id}
            )
            
            items = response.get("Items", [])
            if not items:
                raise HTTPException(status_code=404, detail="No items found for this device")
            
            # Delete all items
            with table.batch_writer() as batch:
                for item in items:
                    batch.delete_item(
                        Key={
                            'deviceId': item['deviceId'],
                            'timestamp': item['timestamp']
                        }
                    )
            
            return {"message": f"Deleted {len(items)} items for device {device_id}"}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to delete: {str(e)}")

# Send command (updated to work with main table)
@app.post("/device/{device_id}/command")
async def send_command(device_id: str, command: str):
    try:
        # Update the latest record with the new command
        response = table.query(
            KeyConditionExpression="deviceId = :d",
            ExpressionAttributeValues={":d": device_id},
            ScanIndexForward=False,
            Limit=1
        )
        
        items = response.get("Items", [])
        if items:
            # Update existing record
            latest_item = items[0]
            table.update_item(
                Key={
                    'deviceId': latest_item['deviceId'],
                    'timestamp': latest_item['timestamp']
                },
                UpdateExpression="SET Command = :cmd",
                ExpressionAttributeValues={":cmd": command}
            )
        else:
            # Create new record with command
            table.put_item(
                Item={
                    "deviceId": device_id,
                    "timestamp": time.strftime('%Y-%m-%dT%H:%M:%S.%fZ'),
                    "Command": command,
                    "TTL": int(time.time()) + (24 * 60 * 60)  # 24 hours TTL
                }
            )
        
        return {"message": "Command sent!"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

# Upload G-code file (updated to work with main table)
@app.post("/device/{device_id}/gcode")
async def upload_gcode(device_id: str, file: UploadFile = File(...)):
    try:
        content = await file.read()
        
        # Store G-code file reference in S3 path format
        gcode_path = f"s3://my-bucket/gcode/{device_id}/{file.filename}"
        
        # Update the latest record with G-code file path
        response = table.query(
            KeyConditionExpression="deviceId = :d",
            ExpressionAttributeValues={":d": device_id},
            ScanIndexForward=False,
            Limit=1
        )
        
        items = response.get("Items", [])
        if items:
            # Update existing record
            latest_item = items[0]
            table.update_item(
                Key={
                    'deviceId': latest_item['deviceId'],
                    'timestamp': latest_item['timestamp']
                },
                UpdateExpression="SET GCodeFile = :gcode",
                ExpressionAttributeValues={":gcode": gcode_path}
            )
        else:
            # Create new record with G-code file
            table.put_item(
                Item={
                    "deviceId": device_id,
                    "timestamp": time.strftime('%Y-%m-%dT%H:%M:%S.%fZ'),
                    "GCodeFile": gcode_path,
                    "TTL": int(time.time()) + (24 * 60 * 60)  # 24 hours TTL
                }
            )
        
        return {"message": f"G-code file reference uploaded! Path: {gcode_path}"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

# Health check endpoint
@app.get("/")
async def root():
    return {"message": "Arduino Device Controller API is running!"}

# Get all devices (bonus endpoint)
@app.get("/devices")
async def get_all_devices():
    try:
        response = table.scan()
        items = response.get("Items", [])
        
        # Get unique device IDs
        device_ids = list(set([item.get("deviceId", "") for item in items]))
        device_ids = [did for did in device_ids if did and not did.endswith(('_commands', '_gcode'))]
        
        return {"devices": device_ids, "total": len(device_ids)}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)