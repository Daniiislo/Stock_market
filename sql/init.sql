-- Initialize database schema for stock market data warehouse
-- This script runs automatically when the PostgreSQL container starts for the first time

-- Create schema for organizing tables
CREATE SCHEMA IF NOT EXISTS stock_data;

-- Set default schema
SET search_path TO stock_data, public;

-- Create stock_market table with proper schema
CREATE TABLE IF NOT EXISTS stock_data.stock_market (
    id SERIAL PRIMARY KEY,
    timestamp BIGINT NOT NULL,
    close DECIMAL(10,2),
    high DECIMAL(10,2),
    low DECIMAL(10,2),
    open_price DECIMAL(10,2),
    volume BIGINT,
    date DATE NOT NULL,
    symbol VARCHAR(10),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create indexes for better query performance
CREATE INDEX IF NOT EXISTS idx_stock_market_symbol ON stock_data.stock_market(symbol);
CREATE INDEX IF NOT EXISTS idx_stock_market_date ON stock_data.stock_market(date);
CREATE INDEX IF NOT EXISTS idx_stock_market_symbol_date ON stock_data.stock_market(symbol, date);

-- Create a view for easy data access
CREATE OR REPLACE VIEW stock_data.daily_stock_prices AS
SELECT 
    symbol,
    date,
    open_price,
    high,
    low,
    close,
    volume,
    (close - open_price) as daily_change,
    ROUND(((close - open_price) / open_price * 100), 2) as daily_change_percent
FROM stock_data.stock_market
ORDER BY symbol, date DESC;

-- Grant permissions for the postgres user
GRANT ALL PRIVILEGES ON SCHEMA stock_data TO postgres;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA stock_data TO postgres;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA stock_data TO postgres;

-- Insert sample comment
COMMENT ON TABLE stock_data.stock_market IS 'Main table for storing stock market OHLCV data';
COMMENT ON VIEW stock_data.daily_stock_prices IS 'View with calculated daily changes and percentages';