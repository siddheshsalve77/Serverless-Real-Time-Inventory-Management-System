-- Table to store current stock levels
CREATE TABLE IF NOT EXISTS inventory_stock (
    product_id VARCHAR(50) PRIMARY KEY,
    product_name VARCHAR(100),
    current_stock INTEGER DEFAULT 0,
    last_updated TIMESTAMP
);

-- Table to log every transaction (history)
CREATE TABLE IF NOT EXISTS inventory_transactions (
    txn_id SERIAL PRIMARY KEY,
    product_id VARCHAR(50),
    transaction_type VARCHAR(20), -- 'SALE', 'RESTOCK', 'RETURN'
    quantity_change INTEGER,
    transaction_timestamp TIMESTAMP
);