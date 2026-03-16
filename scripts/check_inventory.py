import psycopg2
import pandas as pd

def check():
    db_host = 'ecommerce-db.c3wo00cgqlaj.ap-southeast-1.rds.amazonaws.com'
    db_name = 'postgres'
    db_user = 'postgres'
    db_password = 'sidd1234'

    conn = None
    try:
        conn = psycopg2.connect(
            host=db_host,
            database=db_name,
            user=db_user,
            password=db_password
        )
        
        print("--- Current Inventory Status ---")
        df = pd.read_sql("SELECT * FROM inventory_stock ORDER BY product_id", conn)
        print(df)
        
        print("\n--- Last 5 Transactions ---")
        df_txn = pd.read_sql("SELECT * FROM inventory_transactions ORDER BY txn_id DESC LIMIT 5", conn)
        print(df_txn)
        
    except Exception as e:
        print(f"Error: {e}")
    finally:
        if conn:
            conn.close()

if __name__ == "__main__":
    check()