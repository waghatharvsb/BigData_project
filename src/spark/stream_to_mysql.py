import os

from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, from_unixtime
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType


load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "usgs_earthquakes")
MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_PORT = os.getenv("MYSQL_PORT", "3306")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "earthquake_db")
MYSQL_USER = os.getenv("MYSQL_USER", "earthquake_user")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "earthquake_pass")
MYSQL_TABLE = os.getenv("MYSQL_TABLE", "earthquakes")
CHECKPOINT_DIR = os.getenv("SPARK_CHECKPOINT_DIR", "checkpoints/usgs_earthquakes_mysql")


schema = StructType(
    [
        StructField("id", StringType(), False),
        StructField("place", StringType(), True),
        StructField("magnitude", DoubleType(), True),
        StructField("time", LongType(), True),
        StructField("updated", LongType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("depth", DoubleType(), True),
        StructField("alert", StringType(), True),
        StructField("tsunami", IntegerType(), True),
        StructField("source", StringType(), True),
    ]
)


def write_batch_to_mysql(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        print(f"Batch {batch_id}: no rows")
        return

    output_df = batch_df.dropDuplicates(["id"])

    def upsert_partition(rows):
        import mysql.connector

        connection = mysql.connector.connect(
            host=MYSQL_HOST,
            port=int(MYSQL_PORT),
            database=MYSQL_DATABASE,
            user=MYSQL_USER,
            password=MYSQL_PASSWORD,
        )
        cursor = connection.cursor()

        sql = f"""
            INSERT INTO {MYSQL_TABLE}
                (id, place, magnitude, event_time, updated_time, longitude,
                 latitude, depth, alert, tsunami, source)
            VALUES
                (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                place = VALUES(place),
                magnitude = VALUES(magnitude),
                event_time = VALUES(event_time),
                updated_time = VALUES(updated_time),
                longitude = VALUES(longitude),
                latitude = VALUES(latitude),
                depth = VALUES(depth),
                alert = VALUES(alert),
                tsunami = VALUES(tsunami),
                source = VALUES(source)
        """

        values = [
            (
                row["id"],
                row["place"],
                row["magnitude"],
                row["event_time"],
                row["updated_time"],
                row["longitude"],
                row["latitude"],
                row["depth"],
                row["alert"],
                row["tsunami"],
                row["source"],
            )
            for row in rows
        ]

        if values:
            cursor.executemany(sql, values)
            connection.commit()

        cursor.close()
        connection.close()

    output_df.foreachPartition(upsert_partition)

    print(f"Batch {batch_id}: wrote {output_df.count()} rows to MySQL")


def main():
    spark = (
        SparkSession.builder.appName("USGSEarthquakeKafkaToMySQL")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed_df = (
        kafka_df.selectExpr("CAST(value AS STRING) AS json_data")
        .select(from_json(col("json_data"), schema).alias("data"))
        .select("data.*")
    )

    clean_df = (
        parsed_df.filter(col("id").isNotNull())
        .filter(col("latitude").between(-90, 90))
        .filter(col("longitude").between(-180, 180))
        .withColumn("event_time", from_unixtime(col("time") / 1000).cast("timestamp"))
        .withColumn("updated_time", from_unixtime(col("updated") / 1000).cast("timestamp"))
        .select(
            "id",
            "place",
            "magnitude",
            "event_time",
            "updated_time",
            "longitude",
            "latitude",
            "depth",
            "alert",
            "tsunami",
            "source",
        )
    )

    query = (
        clean_df.writeStream.foreachBatch(write_batch_to_mysql)
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_DIR)
        .start()
    )

    print("Spark streaming job started")
    query.awaitTermination()


if __name__ == "__main__":
    main()
