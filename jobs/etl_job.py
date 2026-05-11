"""
StreamFlow ETL Job - PySpark Transformation Pipeline

Reads JSON from landing zone, applies transformations, writes CSV to gold zone.

Pattern: ./data/landing/*.json -> (This Job) -> ./data/gold/
"""
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pathlib import Path
from spark_session_factory import create_spark_session


def run_etl(spark: SparkSession, input_path: str, output_path: str):
    
    transaction_bronze = spark.read.json(path = f"{input_path}/transaction_events", multiLine = True)

    # Flatten json to access elements into dataframe

    transaction_purchase = transaction_bronze.filter(transaction_bronze.transaction_type == "purchase")
    transaction_purchase = transaction_purchase.drop(transaction_bronze.original_transaction_id)

    transaction_refund = transaction_bronze.filter(transaction_bronze.transaction_type == "refund")


    tranaction_chargeback = transaction_bronze.filter(transaction_bronze.transaction_type == "chargeback")


    
   
    
    transaction_silver = transaction_purchase.select(F.col("user_id"),F.col("transaction_id"),
                                                   F.col("total").alias("purchase_price"),
                                                   F.col("currency"),
                                                   F.col("shipping_address"),
                                                   F.col("billing_address"),
                                                   F.col("transaction_type")
                                                   )
    
    transaction_silver = transaction_silver.withColumn("billing_address", 
                                                    F.concat(transaction_silver.billing_address.street, F.lit(" "),transaction_silver.billing_address.city,
                                                    F.lit(","), transaction_silver.billing_address.state, F.lit(" "), transaction_silver.billing_address.zip_code, 
                                                    F.lit(" "), transaction_silver.billing_address.country))
    
    transaction_silver = transaction_silver.withColumn("shipping_address", 
                                                    F.concat(transaction_silver.shipping_address.street, F.lit(" "),transaction_silver.shipping_address.city,
                                                    F.lit(","), transaction_silver.shipping_address.state, F.lit(" "), transaction_silver.shipping_address.zip_code, 
                                                    F.lit(" "), transaction_silver.shipping_address.country))


    transaction_gold = transaction_silver.sort(transaction_silver.user_id)                                                       
    
    transaction_gold.show(truncate=False)
 
    transaction_gold.write.mode("append").parquet(output_path + "/transaction_events")
    



    user_bronze = spark.read.json(path = f"{input_path}/user_events", multiLine = True)

    user_silver = user_bronze.select(F.col("user_id"), F.col("event_id"), F.col("event_type"), F.col("device"), F.col("browser"), F.col("timestamp"))

    user_silver.createOrReplaceTempView("table")

    user_silver = spark.sql("""
             SELECT *
             FROM table
             ORDER BY user_id, timestamp
              """)
    
    user_silver.show()

    user_silver.write.mode("append").parquet(output_path + "/user_events") 


    
    """
    Main ETL pipeline: read -> transform -> write.
    
    Args:
        spark: Active SparkSession
        input_path: Landing zone path (e.g., '/opt/spark-data/landing/*.json')
        output_path: Gold zone path (e.g., '/opt/spark-data/gold')
    """
    # TODO: Implement
    pass


if __name__ == "__main__":

    spark = create_spark_session("etl_job")



    INPUT_PATH = "/opt/spark-data/landing"
    OUTPUT_PATH = "/opt/spark-data/gold"

    # Local Testing
    # PARENT_DIRECTORY = str(Path(__file__).resolve().parent.parent)
    # INPUT_PATH = "/home/sandh/project-1/data/landing"
    # OUTPUT_PATH = "/home/sandh/project-1/data/gold"

    run_etl(spark, INPUT_PATH, OUTPUT_PATH)

    spark.stop()

    # TODO: Create SparkSession, parse args, run ETL
    pass