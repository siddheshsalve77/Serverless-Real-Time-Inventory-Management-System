import boto3
import json
import random
import time
from datetime import datetime
from faker import Faker

# Configuration
BUCKET_NAME = 'inventory-stream-siddhesh'
REGION = 'ap-southeast-1' # Singapore Region

fake = Faker()

# Simulating a product catalog
products = [
    {'product_id': 'P1001', 'name': 'Laptop'},
    {'product_id': 'P1002', 'name': 'Mouse'},
    {'product_id': 'P1003', 'name': 'Keyboard'},
    {'product_id': 'P1004', 'name': 'Monitor'},
    {'product_id': 'P1005', 'name': 'Headphones'}
]

def generate_transaction():
    """Generates a single random inventory event"""
    product = random.choice(products)
    txn_type = random.choice(['SALE', 'RESTOCK', 'RETURN'])
    
    if txn_type == 'SALE':
        qty = random.randint(1, 5) * -1 # Sales decrease stock
    elif txn_type == 'RESTOCK':
        qty = random.randint(10, 50)    # Restocks increase stock
    else: # RETURN
        qty = random.randint(1, 3)      # Returns increase stock

    event = {
        'event_id': fake.uuid4(),
        'product_id': product['product_id'],
        'product_name': product['name'],
        'transaction_type': txn_type,
        'quantity_change': qty,
        'timestamp': datetime.now().isoformat()
    }
    return event

def upload_to_s3(event):
    """Uploads the single event as a JSON file to S3"""
    s3_client = boto3.client('s3', region_name=REGION)
    
    # Create a unique filename based on timestamp
    filename = f"transactions/{datetime.now().strftime('%Y%m%d%H%M%S')}_{event['event_id']}.json"
    
    s3_client.put_object(
        Bucket=BUCKET_NAME,
        Key=filename,
        Body=json.dumps(event)
    )
    print(f"Uploaded: {filename} - Type: {event['transaction_type']} - Qty: {event['quantity_change']}")

def run_simulation(num_events=10, delay=2):
    """Simulates a stream of events"""
    print(f"Starting simulation for {num_events} events...")
    for _ in range(num_events):
        event = generate_transaction()
        upload_to_s3(event)
        time.sleep(delay) # Wait for a few seconds to simulate real-time

if __name__ == "__main__":
    # Run 10 events, 2 seconds apart
    run_simulation(num_events=10, delay=2)