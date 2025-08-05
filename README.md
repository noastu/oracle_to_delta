# Oracle to Delta ETL Pipeline

This project provides an ETL (Extract, Transform, Load) pipeline to move data from Oracle databases to Delta Lake tables using PySpark and Databricks.

## Project Structure

- `oracle_to_delta.py`  
  Main ETL script that reads configuration, extracts data from Oracle, transforms it, and loads it into Delta tables.
- `project_tools.py`  
  Utility functions for column name sanitization and schema comparison.
- `etl_config.yaml`  
  YAML configuration file specifying source Oracle connection details, tables to extract, and Delta storage settings.
- `README.md`  
  Project documentation.

## Disclaimer

**Do not commit real secrets, passwords, or sensitive configuration values to your repository.**  
Always use placeholders or environment-based secret management (such as Databricks secrets) for credentials and sensitive information.  
Provide only sample or template configuration files (with example values) in public repositories.

## How It Works

1. **Configuration**  
   The pipeline reads settings from [`etl_config.yaml`](etl_config.yaml), including Oracle connection info, tables to process, and Delta storage locations.

2. **Extraction**  
   For each active table in the config, data is extracted from Oracle using JDBC.

3. **Transformation**  
   - Column names are sanitized using [`remove_invalid_column_chars`](project_tools.py).
   - Data types are mapped from Oracle to Spark/Delta types.
   - Schema changes are detected using [`compare_schema`](project_tools.py).

4. **Loading**  
   - Data is written to Delta tables in the specified container and path.
   - Schema changes and ETL metrics are logged.

## Configuration

Edit [`etl_config.yaml`](etl_config.yaml) to specify:

- Oracle connection details (`host`, `port`, `service_name`, `credential`)
- Tables to extract (name, active status, max columns for incremental loads)
- Delta storage settings (`container`, `container_path`, `schema`)

## Running the Pipeline

1. Ensure you have access to Databricks and the required secrets for Oracle credentials.
2. Upload the scripts and config file to your Databricks workspace.
3. Run `oracle_to_delta.py` as a Databricks notebook or job.

## Utility Functions

- [`remove_invalid_column_chars`](project_tools.py): Cleans column names for Delta compatibility.
- [`compare_schema`](project_tools.py): Compares DataFrame schema to existing Delta table and logs differences.

## Requirements

- Databricks Runtime with Delta Lake and PySpark
- Oracle JDBC driver
- Python packages: `pandas`, `pyyaml`