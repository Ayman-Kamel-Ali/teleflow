-- TeleFlow DB initialisation
-- Runs once on postgres container first start

-- Create the application database
CREATE DATABASE teleflow_db;

-- Connect to it and create schemas
\connect teleflow_db

CREATE USER teleflow WITH PASSWORD 'teleflow123';
GRANT ALL PRIVILEGES ON DATABASE teleflow_db TO teleflow;

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

GRANT ALL ON SCHEMA bronze TO teleflow;
GRANT ALL ON SCHEMA silver TO teleflow;
GRANT ALL ON SCHEMA gold   TO teleflow;
