# Stock Market Data Pipeline

This is a complete stock market data pipeline using Apache Airflow, Apache Spark, MinIO, and Metabase. The pipeline collects stock price data from APIs, processes and stores the data, then loads it into a data warehouse for analysis.

## 🏗️ System Architecture

![alt text](assets/images/image.png)

## 📋 System Requirements

- **Docker Desktop**: Latest version
- **Astro CLI**: For managing Airflow projects
- **RAM**: Minimum 8GB (recommended 16GB)
- **Disk space**: Minimum 10GB free space

## 🚀 Deployment Guide

### Step 1: Install Astro CLI

#### Windows (PowerShell):

```powershell
# Using Chocolatey
choco install astro

# Or using winget
winget install -e --id Astronomer.Astro
```

#### macOS:

```bash
# Using Homebrew
brew install astro
```

#### Linux:

```bash
curl -sSL install.astronomer.io | sudo bash -s
```

### Step 2: Clone and setup project

```bash
# Clone project (if from git repository)
git clone <repository-url>
cd Stock_market_pipeline

# Or if you already have the project locally, navigate to the directory
cd path/to/Stock_market_pipeline
```

### Step 3: Build required Docker images

This project requires building 3 custom Docker images:

#### 3.1 Build Spark Master image

```bash
docker build -t airflow/spark-master ./spark/master
```

#### 3.2 Build Spark Worker image

```bash
docker build -t airflow/spark-worker ./spark/worker
```

#### 3.3 Build Stock Transform application image

```bash
docker build -t airflow/stock-app ./spark/notebooks/stock_transform
```

### Step 4: Configure Airflow connections

Create `airflow_settings.yaml` file to configure connections:

```yaml
# airflow_settings.yaml
airflow:
  connections:
    - conn_id: stock_api
      conn_type: http
      conn_host: https://query1.finance.yahoo.com
      conn_extra:
        endpoint: "/v8/finance/chart/"
        headers:
          User-Agent: "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"

    - conn_id: minio
      conn_type: s3
      conn_login: minio
      conn_password: minio123
      conn_host: http://host.docker.internal:9000
      conn_extra:
        endpoint_url: "http://host.docker.internal:9000"
        aws_access_key_id: "minio"
        aws_secret_access_key: "minio123"

    - conn_id: postgres
      conn_type: postgres
      conn_host: postgres-dw
      conn_login: postgres
      conn_password: postgres123
      conn_schema: stock_market_dw
      conn_port: 5432

  variables:
    - variable_name: stock_symbol
      variable_value: "NVDA" # Can be changed to other symbols like AAPL, TSLA, etc.
```

### Step 5: Start the project with Astro

```bash
# Initialize Airflow environment
astro dev start
```

This command will:

- Build Airflow Docker image
- Start all services (Airflow, PostgreSQL, MinIO, Spark, Metabase)
- Deploy DAGs and dependencies

### Step 6: Verify services

After successful startup, services will be available at:

- **Airflow UI**: http://localhost:8080

  - Username: `admin`
  - Password: `admin`

- **MinIO Console**: http://localhost:9001

  - Username: `minio`
  - Password: `minio123`

- **Spark Master UI**: http://localhost:8082

- **Spark Worker UI**: http://localhost:8081

- **Metabase**: http://localhost:3000

- **PostgreSQL Data Warehouse**: localhost:5433
  - Database: `stock_market_dw`
  - Username: `postgres`
  - Password: `postgres123`

## 📊 Pipeline Workflow

### 1. **is_api_available** (Sensor Task)

- Check availability of Yahoo Finance API
- Retry every 30 seconds for a maximum of 5 minutes

### 2. **get_stock_prices** (Python Task)

- Fetch stock price data from Yahoo Finance API
- Return JSON data containing OHLCV information (Open, High, Low, Close, Volume)

### 3. **store_prices** (Python Task)

- Store raw data in MinIO bucket
- Organize by structure: `stock-market/{symbol}/{date}/prices.json`

### 4. **format_prices** (Docker Task - Spark)

- Use Apache Spark to transform data
- Convert JSON to structured CSV format
- Save results to MinIO at: `stock-market/{symbol}/{date}/formatted_prices/`

### 5. **get_formatted_csv** (Python Task)

- Find and return the path of the formatted CSV file

### 6. **load_to_dw** (Astro SDK Task)

- Load data from MinIO to dedicated PostgreSQL Data Warehouse
- Store data in `stock_data.stock_market` table with proper schema
- Includes automated indexing for optimal query performance

## Database Schema

The project uses a dedicated PostgreSQL database separate from Airflow's metadata database. The data warehouse includes:

### Main Table: `stock_data.stock_market`
```sql
CREATE TABLE stock_data.stock_market (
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
```

### Analytics View: `stock_data.daily_stock_prices`
- Pre-calculated daily changes and percentages
- Optimized for dashboard queries
- Includes `daily_change` and `daily_change_percent` fields

### Indexes
- `idx_stock_market_symbol`: For symbol-based queries
- `idx_stock_market_date`: For date-based queries  
- `idx_stock_market_symbol_date`: For combined symbol and date queries

## 🖥️ Management and Monitoring
### View logs

```bash
# View logs of all services
astro dev logs

# View logs of specific service
astro dev logs webserver
astro dev logs scheduler
```

### Restart services

```bash
# Restart everything
astro dev restart

# Stop and start again
astro dev stop
astro dev start
```

### Debug DAG

```bash
# Test DAG syntax
astro dev run dags test stock_market

# Test specific task
astro dev run tasks test stock_market is_api_available 2024-01-01
```

## 🛠️ Advanced Configuration

### Change stock symbol

1. Go to Airflow UI → Admin → Variables
2. Edit `stock_symbol` value to desired symbol (e.g., "AAPL", "TSLA", "GOOGL")

### Configure schedule

In `dags/stock_market.py` file, change the `schedule` parameter:

```python
@dag(
    start_date=days_ago(1),
    schedule="0 9 * * 1-5",  # Run at 9AM, Monday-Friday
    catchup=False,
    tags=["stock_market"],
)
```

## 🔍 Troubleshooting

### 1. Spark job stuck

```bash
# Restart Airflow
astro dev kill
astro dev start
```

### 2. MinIO connection issues

- Check MinIO service is running: http://localhost:9001
- Verify credentials in airflow_settings.yaml

### 3. Memory issues

- Increase memory for Docker Desktop (Settings → Resources → Advanced)
- Recommend minimum 8GB RAM

### 4. Port conflicts

If there are port conflicts, change in `docker-compose.override.yml`:

```yaml
ports:
  - "9000:9000" # Change the first port
```

## 📈 Data Analysis with Metabase

1. Access http://localhost:3000
2. Setup connection to PostgreSQL Data Warehouse:
   - Host: `postgres-dw`
   - Port: `5432`
   - Database: `stock_market_dw`
   - Username: `postgres`
   - Password: `postgres123`
3. Create dashboard from `stock_data.stock_market` table or use the `stock_data.daily_stock_prices` view for enhanced analytics

## 🧪 Testing

```bash
# Run unit tests
astro dev pytest tests/

# Test DAG integrity
astro dev run dags test stock_market
```
