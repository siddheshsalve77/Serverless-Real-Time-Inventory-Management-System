import json
import boto3
import pg8000
import ssl
import os

# Database Configuration
DB_HOST = 'ecommerce-db.c3wo00cgqlaj.ap-southeast-1.rds.amazonaws.com'
DB_NAME = 'postgres'
DB_USER = 'postgres'
DB_PASSWORD = 'sidd1234'

def lambda_handler(event, context):
    # 1. Parse S3 Event
    for record in event['Records']:
        bucket_name = record['s3']['bucket']['name']
        file_key = record['s3']['object']['key']
        
        print(f"Processing file: {file_key}")
        
        # 2. Read File from S3
        s3 = boto3.client('s3')
        try:
            response = s3.get_object(Bucket=bucket_name, Key=file_key)
            content = response['Body'].read().decode('utf-8')
            data = json.loads(content)
            
            # 3. Update Database
            update_database(data)
            
        except Exception as e:
            print(f"Error: {e}")
            raise e
            
    return {'statusCode': 200, 'body': 'Success'}

def update_database(data):
    conn = None
    try:
        # SSL Configuration (Required for RDS)
        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE

        # Connect using pg8000
        conn = pg8000.connect(
            host=DB_HOST,
            database=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD,
            ssl_context=ssl_context
        )
        
        cur = conn.cursor()
        
        product_id = data['product_id']
        product_name = data['product_name']
        qty_change = data['quantity_change']
        txn_type = data['transaction_type']
        txn_time = data['timestamp']
        
        print(f"Updating DB for {product_id}...")
        
        # A. Insert Log
        cur.execute(
            "INSERT INTO inventory_transactions (product_id, transaction_type, quantity_change, transaction_timestamp) VALUES (%s, %s, %s, %s)",
            (product_id, txn_type, qty_change, txn_time)
        )
        
        # B. Upsert Stock
        cur.execute(
            """
            INSERT INTO inventory_stock (product_id, product_name, current_stock, last_updated)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (product_id)
            DO UPDATE SET
                current_stock = inventory_stock.current_stock + EXCLUDED.current_stock,
                last_updated = EXCLUDED.last_updated
            """,
            (product_id, product_name, qty_change, txn_time)
        )
        
        conn.commit()
        cur.close()
        print(f"Successfully updated {product_id}")
        
    except Exception as e:
        print(f"DB Error: {e}")
        if conn:
            conn.rollback()
    finally:
        if conn:
            conn.close()