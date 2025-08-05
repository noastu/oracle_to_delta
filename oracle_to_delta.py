# Databricks notebook source
import sys
import os
import time
import uuid
import pandas as pd
import yaml
from pandas import DataFrame
from datetime import datetime
from delta.tables import *
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, BooleanType, DecimalType
from pyspark.sql.functions import col
from pyspark.errors import PySparkException
sys.path.append(os.path.abspath('..'))
from project_tools import remove_invalid_column_chars, compare_schema

# COMMAND ----------

with open('../etl_config.yaml', 'r') as file:
    config_data = yaml.safe_load(file)

# COMMAND ----------

def generate_data_types(owner, tbl_name, db_host, user, password, schema_df):
    # First get schema from oracle
    _sql = """
        SELECT 
            t.COLUMN_NAME,
            t.DATA_TYPE,
            t.DATA_LENGTH,
            t.DATA_PRECISION,
            t.DATA_SCALE,
            c.CONSTRAINT_TYPE
        FROM 
            all_tab_columns t
            LEFT OUTER JOIN 
                (
                SELECT
                a.column_name
                ,c.CONSTRAINT_TYPE
                FROM 
                    all_constraints  c 
                    LEFT OUTER JOIN  all_cons_columns a ON (a.owner = c.owner AND a.constraint_name = c.constraint_name)
                WHERE 
                    c.OWNER = '{0}' 
                    AND c.TABLE_NAME = '{1}' 
                    AND c.CONSTRAINT_TYPE = 'P'
                ORDER BY 
                    a.TABLE_NAME, c.CONSTRAINT_TYPE
                    ) c on t.COLUMN_NAME = c.COLUMN_NAME
        WHERE 
            t.OWNER = '{0}' and t.TABLE_NAME = '{1}'  
        ORDER BY 
            COLUMN_ID""".format(owner, tbl_name)

    # Read table info from Oracle
    _df =  (spark.read
                .format("jdbc")
                .option("driver", "oracle.jdbc.driver.OracleDriver")
                .option("url", f"jdbc:oracle:thin:@{db_host}")
                .option("query", _sql)
                .option("user", user)
                .option("password", password)
                .option("where", "1=1")
                .option("fetchsize", 1000)
                .load()
            )
    # resolve user warning for decimal types befor converting to Pandas
    _df = _df.withColumn('DATA_LENGTH', col('DATA_LENGTH').cast(IntegerType())) \
             .withColumn('DATA_PRECISION', col('DATA_PRECISION').cast(IntegerType())) \
             .withColumn('DATA_SCALE', col('DATA_SCALE').cast(IntegerType()))
    _df = _df.toPandas()
    _df['sql_type'] = ''
    _df['DATA_LENGTH'] = _df['DATA_LENGTH'].fillna(0).astype(int)
    _df['DATA_PRECISION'] = _df['DATA_PRECISION'].fillna(0).astype(int)
    _df['DATA_SCALE'] = _df['DATA_SCALE'].fillna(0).astype(int)

    # Run through df and map types using logic
    for i, row in _df.iterrows():
        name = row['COLUMN_NAME']
        type = row['DATA_TYPE']
        length = row['DATA_LENGTH']
        precision = row['DATA_PRECISION']
        scale = row['DATA_SCALE']
        is_pk = row['CONSTRAINT_TYPE']
        # This section will need to be added to to cover more types, right now it fails if it can't map something (could default to varchar(max)?)
        if 'char' in type.lower():
            _df.at[i, 'sql_type'] = f'CAST({name} AS STRING) {name}'
        elif 'timestamp' in type.lower() or 'date' in type.lower():
            _df.at[i, 'sql_type'] = f'CAST({name} AS TIMESTAMP) {name}'
        elif 'number' in type.lower():
            if (pd.isnull(scale) and pd.isnull(precision)) or (precision > 1 and int(scale) == 0) or (precision == 0 and int(scale) == 0):
                _df.at[i, 'sql_type'] = f'CAST({name} AS BIGINT) {name}'
            elif int(precision) == 1 and int(scale) == 0:
                _df.at[i, 'sql_type'] = f'CAST({name} AS INT) {name}'
            elif int(precision) > 0:
                _df.at[i, 'sql_type'] = f'CAST({name} AS DECIMAL({int(precision)}, {int(scale)})) {name}'
        else:
            _df.at[i, 'sql_type'] = 'UNDEFINED'
            raise RuntimeError('Oracle data type not properly mapped | column: {}, type: {}, precision: {}, scale: {}'.format(name, type, precision, scale))

    # convert datatype in Spark Temp View and generate dataframe
    schema_df.createOrReplaceTempView(f"schema_df_view_{tbl_name}")
    query = 'SELECT\n'
    for i, row in _df.iterrows():
        if i+1 < len(_df):
            query += f"{row['sql_type']},\n"
        else:
            query += f"{row['sql_type']}\n"
    query += f"FROM schema_df_view_{tbl_name};"
    output_df = spark.sql(query)
    spark.catalog.dropTempView(f"schema_df_view_{tbl_name}")
    return output_df

# COMMAND ----------

# All tables are fully refreshed on Sundays, partial for applicable tables otherwise
weekno = datetime.today().weekday()
# get credentials
source = config_data['source']
database_host = source['location']['host'] + ':' + str(source['location']['port']) + '/' + source['location']['service_name']
user_secret = source['location']['credential'].split('@')[0]
scope_secret = source['location']['credential'].split('@')[1]
secret = dbutils.secrets.get(scope=scope_secret, key=user_secret)
container = source['storage']['container']
container_path = source['storage']['container_path']
schema = source['storage']['schema']
delta_table_path = f"/mnt/{container}{container_path}"

# COMMAND ----------

# All tables are fully refreshed on Sundays, partial for applicable tables otherwise
weekno = datetime.today().weekday()

# update table keys
table_key_query = """SELECT
    c.owner
    ,a.table_name
    ,a.column_name
    ,a.constraint_name
    ,CASE c.CONSTRAINT_TYPE
        WHEN 'R' THEN 'FK'
        WHEN 'P' THEN 'PK'
        WHEN 'U' THEN 'UK'
    END as KEY_TYPE
    ,c_pk.table_name      r_table_name
    ,c_pk.constraint_name r_pk
    ,cc_pk.column_name    r_column_name
FROM 
    all_constraints  c 
    LEFT OUTER JOIN  all_cons_columns a      ON (a.owner                 = c.owner                   AND a.constraint_name   = c.constraint_name     )
    LEFT OUTER JOIN all_constraints  c_pk    ON (c.r_owner               = c_pk.owner                AND c.r_constraint_name = c_pk.constraint_name  )
    LEFT OUTER JOIN all_cons_columns cc_pk   on (cc_pk.constraint_name   = c_pk.constraint_name      AND cc_pk.owner         = c_pk.owner            )
WHERE 
    c.OWNER IN (Test1','Test2') 
    AND c.CONSTRAINT_TYPE IN ('R', 'P', 'U')
ORDER BY 
    a.TABLE_NAME, c.CONSTRAINT_TYPE
"""

key_table_name = f"{delta_table_path}/z_key_tables"

key_df =  (spark.read
            .format("jdbc")
            .option("driver", "oracle.jdbc.driver.OracleDriver")
            .option("url", f"jdbc:oracle:thin:@{database_host}")
            .option("query", table_key_query)
            .option("user", user_secret)
            .option("password", secret)
            .option("where", "1=1")
            .option("fetchsize", 1000)
            .load()
        )
# clean up column names
for col_name in key_df.columns:
    if any(s in col_name for s in [' ', ',', ';', '{', '}', '(', ')', '\n', '\t', '=']):
        key_df = key_df.withColumnRenamed(col_name, remove_invalid_column_chars(col_name))

# overwrite key tables
if key_df.count() > 0:
    key_df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(key_table_name)
else:
    pass
key_df = spark.read.format("delta").load(key_table_name)
key_df.createOrReplaceTempView("keys")

# COMMAND ----------

# log record collection
update_metrics = []
# loop through source tables for etl
for table in source['tables']:
    try:
        # skip tables that are not active
        if table['active'] == 'false':
            continue
        
        # start tracking time
        start_time = time.time()
        query_start_time = time.time()

        # create metadata variables
        table_name = table['name']
        max_column = table['max_column']
        output_table_name = table['name']

        # format name for delta table
        if output_table_name == '':
            output_table_name = table_name.lower().replace('.', '_')
        else:
            output_table_name = output_table_name.lower().replace('.', '_')
        if spark.catalog.tableExists(f'{schema}.{output_table_name}'):
            delta_df = spark.read.table(f'{schema}.{output_table_name}')
        else:
            delta_df = None
        # check for partial uploads unless it's sunday
        if weekno < 7 and '_ref_' not in output_table_name: 
            # query delta table for max id
            if len(max_column) > 1 and delta_df is not None:
                if table_name == 'Test_table_999':
                    id_col_val = 'test_id'
                else:
                    id_column = spark.sql("SELECT column_name FROM keys where KEY_TYPE = 'PK' AND TABLE_NAME = {table_val}", table_val=table_name)
                    id_col_val = id_column.first()[0]
                # assign max column
                max_cols = {}
                for c in max_column.split(';'):
                    max_id = delta_df.agg({c: 'max'}).collect()[0][0]
                    if 'ID' in c:
                        max_cols[c] = int(max_id)
                    if 'DT' in c or 'DATETIME' in c:
                        max_cols[c] = f"TIMESTAMP '{str(max_id)}'"
                # generate SQL for partial upload
                where_builder = []
                for k, v in max_cols.items():
                    where_builder.append(f"{k} > {v}")
                new_records_query = ' or '.join([x for x in where_builder])
                pushdown_query = f"SELECT DISTINCT * FROM {table_name} WHERE ({id_col_val} IS NOT NULL) AND ({new_records_query})"
                merge = True
            # no partial query
            else:
                pushdown_query = f"SELECT DISTINCT * FROM {table_name}"
                merge = False
        
        # select everything for full refresh
        else:
            pushdown_query = f"SELECT DISTINCT * FROM {table_name}"
            merge = False
        
        # query Oracle table to get new records
        df =  (spark.read
            .format("jdbc")
            .option("driver", "oracle.jdbc.driver.OracleDriver")
            .option("url", f"jdbc:oracle:thin:@{database_host}")
            .option("query", pushdown_query)
            .option("user", user_secret)
            .option("password", secret)
            .option("where", "1=1")
            .option("fetchsize", 1000000)
            .load()
        )
        # convert column schema to Delta
        df = generate_data_types(owner=table_name.split('.')[0],
                                        tbl_name=table_name.split('.')[1],
                                        db_host=database_host,
                                        user=user_secret,
                                        password=secret,
                                        schema_df=df)
        # clean up column names
        for col_name in df.columns:
            if any(s in col_name for s in [' ', ',', ';', '{', '}', '(', ')', '\n', '\t', '=']):
                df = df.withColumnRenamed(col_name, remove_invalid_column_chars(col_name))
        query_etl_time = round(((time.time() - query_start_time) / 60), 3)
        write_start_time = time.time()
        # update table if source dataframe has records; merge if partial, overwrite otherwise
        if df.count() > 0:
            schema_check = compare_schema(df,  f'{schema}.{output_table_name}')
            if schema_check.count() > 0:
                schema_check.write.format("delta").mode("append").save(f'{delta_table_path}/etl_schema_changes')
                spark.sql(f"""
                            create table if not exists {schema}.etl_schema_changes
                            using delta
                            location '{delta_table_path}/etl_schema_changes'
                            """)
            delta_table = DeltaTable.forPath(spark, f'{delta_table_path}/{output_table_name}')
            if merge:
                delta_table.alias("target") \
                    .merge(df.alias("source"), f"target.{id_col_val} = source.{id_col_val}") \
                    .withSchemaEvolution() \
                    .whenMatchedUpdateAll() \
                    .whenNotMatchedInsertAll() \
                    .execute()
            else:
                df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(f'{delta_table_path}/{output_table_name}')
            spark.sql(f"""
                            create table if not exists {schema}.{output_table_name}
                            using delta
                            location '{delta_table_path}/{output_table_name}'
                            """)
        else:
            pass
        write_etl_time = round(((time.time() - write_start_time) / 60), 3)
        display(f'Table: {output_table_name} | Total Records:{df.count()}')      
        # log etl metrics
        etl_time = round(((time.time() - start_time) / 60), 3)
        dest_count = delta_df.count()
        log_dict = {'Table_Name': table_name,
                    'LastUpdate_DateTime': datetime.now(),
                    'LastUpdate_Duration_Minutes': etl_time, 
                    'LastUpdate_nRows': df.count(),
                    'LastUpdate_nRows_Dest': dest_count,
                    'LastUpdate_nCols': len(df.columns),
                    'LastUpdate_Result': 'Success',
                    'QueryUpdate_Duration_Minutes': query_etl_time,
                    'WriteUpdate_Duration_Minutes': write_etl_time
                    }

    except (PySparkException, Exception) as ex:
        # on failure log error and continue to next table
        etl_time = round(((time.time() - start_time) / 60), 3)
        log_dict = {'Table_Name': table_name,
                            'LastUpdate_DateTime': datetime.now(), 
                            'LastUpdate_Duration_Minutes': etl_time, 
                            'LastUpdate_nRows': 0,
                            'LastUpdate_nRows_Dest': 0,
                            'LastUpdate_nCols': 0,
                            'LastUpdate_Result': str(ex),
                            'QueryUpdate_Duration_Minutes': 0,
                            'WriteUpdate_Duration_Minutes': 0}
        update_metrics.append(log_dict)
        continue
    # collect metrics
    update_metrics.append(log_dict)

# COMMAND ----------

# append etl log metrics to table 
df_metrics = spark.createDataFrame(update_metrics)
df_metrics.write.format("delta").mode('append').option("mergeSchema", "true").save(f'{delta_table_path}/etl_log')
spark.sql(f"""create table if not exists {schema}.etl_log
              using delta
              location '{delta_table_path}/etl_log'""")
df_metrics.show(df_metrics.count())