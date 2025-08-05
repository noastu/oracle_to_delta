from pyspark.sql import SparkSession
from pyspark.sql.functions import current_date, expr, lit

def remove_invalid_column_chars(column_name: str):
    '''
    Function to remove invalid Delta format characters from column names
    inputs: column_name (str)
    outputs: reformatted column_name (str)
    '''
    _dict_replace = {
        ' ': '_',
        ',': '',
        ';': '',
        '{': '',
        '}': '',
        '(': '',
        ')': '',
        '\n': '_',
        '\t': '_',
        '=': '',
    }

    _fixed_col_name = column_name
    for key in _dict_replace.keys():
        _fixed_col_name = _fixed_col_name.replace(key, _dict_replace[key])

    return _fixed_col_name

def compare_schema(current_data, table):
    """
    Function to compare schema changes between dataframe and existing Delta table
    inputs: current_data (spark.sql.DataFrame),
            table (str)
    outputs: Spark DataFrame of schema changes (spark.sql.DataFrame)
    """
    spark = SparkSession.builder.getOrCreate()
    max_schema = spark.createDataFrame([(c[0], c[1]) for c in current_data.dtypes], ['column_name_new', 'data_type_new'])
    if spark.catalog.tableExists(table):
        previous_data = spark.sql(f"""select * from {table}""")
        prev_schema = spark.createDataFrame([(c[0], c[1]) for c in previous_data.dtypes], ['column_name_existing', 'data_type_existing'])
        schema_change = max_schema.join(prev_schema, max_schema.column_name_new == prev_schema.column_name_existing, how='fullouter')
        schema_change = schema_change.withColumn("mismatch_desc", expr("CASE WHEN column_name_new is null THEN 'Existing Column not in New Table' WHEN column_name_existing is null THEN 'New Column not in Existing Table' WHEN data_type_existing <> data_type_new THEN 'Data Type Mismatch' ELSE null END")) \
                            .withColumn('date_modified', lit(current_date())) \
                            .withColumn('database_table', lit(table))
        records =  schema_change.filter(schema_change.mismatch_desc.isNotNull())
        return records
    else:
        schema_change = max_schema
        schema_change = schema_change.withColumn('column_name_existing', None) \
                            .withColumn('data_type_existing', None) \
                            .withColumn('mismatch_desc', 'New Column not in Existing Table') \
                            .withColumn('date_modified', lit(current_date())) \
                            .withColumn('database_table', lit(table))
        records =  schema_change.filter(schema_change.mismatch_desc.isNotNull())
        return records