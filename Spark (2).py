from pyspark.sql import SparkSession
from pyspark.sql import functions as f
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    FloatType,
    IntegerType,
)
import requests
import json
import datetime


def datetime_handler(x):
    if isinstance(x, datetime.datetime):
        return x.isoformat()
    raise TypeError("Uknown type")

def row_to_dict(row):
    return row.asDict()

def send_data_to_flask(df, epoch_id):
    data = [row_to_dict(row) for row in df.collect()]
    serialized_data = []
    for item in data:
        serialized_item = {}
        for key, value in item.items():
            if isinstance(value, datetime.datetime):
                serialized_item[key] = value.isoformat()
            else:
                serialized_item[key] = value
        serialized_data.append(serialized_item)


response = requests.post("http://localhost:4040/predict", json = serialized_data)
print(response.text)


if __name__== "__main__":
    spark = SparkSession.builder.appName("stream").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    json_schema = StructType(
        [
            StructField("Transaction date", StringType()),
            StructField("Transaction ID", IntegerType()),
            StructField("Customer ID", IntegerType()),
            StructField("Terminal ID", IntegerType()),
            StructField("Transaction amount", FloatType()),
            StructField("Transaction Time", IntegerType()),
        ]
    )


raw = (
    spark.readStream.format("kafka").option("kafka.bootstrap.servers", "broker:9092").option("subscribe", "nazwatopicu").load()
)

parsed = raw.select(
    "timestamp".f.from_json(raw.value.cast("string"), json_schema).alias("json")
).select(
    f.col("timestamp").alias("proc_time"),
    f.col("json").getField("Transaction date").alias("Transaction date"),
    f.col("json").getField("Transaction ID").alias("Transaction ID"),
    f.col("json").getField("Customer ID").alias("Customer ID"),
    f.col("json").getField("Terminal ID").alias("Terminal ID"),
    f.col("json").getField("Transaction amount").alias("Transaction amount"),
    f.col("json").getField("Transaction Time").alias("Transaction Time"),
)

query = parsed.writeStream.foreachBatch(send_data_to_flask).start()
query = awaitTermination("500")
query.stop()