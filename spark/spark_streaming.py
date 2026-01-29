from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StringType, StructType, StructField, IntegerType, BooleanType, FloatType
from nltk.sentiment import SentimentIntensityAnalyzer
import nltk
import uuid
import re


def analyze_sentiment(text):
    analyzer = SentimentIntensityAnalyzer()
    sentiment = analyzer.polarity_scores(text)
    return sentiment['compound']

sentiment_udf = F.udf(analyze_sentiment, FloatType())


def detect_country(text):
    if not text:
        return None
    text_lower = text.lower()
    countries = {
        'china': ['china', 'chinese', 'beijing', 'shanghai'],
        'vietnam': ['vietnam', 'vietnamese', 'hanoi', 'saigon'],
        'usa': ['usa', 'america', 'american', 'united states'],
        'uk': ['uk', 'britain', 'british', 'england', 'london'],
        'japan': ['japan', 'japanese', 'tokyo'],
        'korea': ['korea', 'korean', 'seoul'],
        'india': ['india', 'indian', 'delhi', 'mumbai'],
        'russia': ['russia', 'russian', 'moscow'],
        'france': ['france', 'french', 'paris'],
        'germany': ['germany', 'german', 'berlin']
    }
    for country, keywords in countries.items():
        for keyword in keywords:
            if re.search(r'\b' + keyword + r'\b', text_lower):
                return country
    return None

country_udf = F.udf(detect_country, StringType())


def make_uuid():
    return F.udf(lambda: str(uuid.uuid1()), StringType())()

# define schema
cmt_schema = StructType([
    StructField("id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("author", StringType(), True),
    StructField("body", StringType(), True),
    StructField("subreddit", StringType(), True),
    StructField("up_votes", IntegerType(), True),
    StructField("down_votes", IntegerType(), True),
    StructField("over_18", BooleanType(), True),
    StructField("timestamp", FloatType(), True),
    StructField("permalink", StringType(), True)
])

spark = (
    SparkSession
        .builder
        .appName("spark_streaming")
        .master("spark://spark-master:7077")
        .config("spark.cassandra.connection.host", "cassandra")
        .config("spark.cassandra.connection.port", "9042")
        .config("spark.cassandra.output.consistency.level", "QUORUM")
        .config("spark.cassandra.auth.username", "cassandra")
        .config("spark.cassandra.auth.password", "cassandra")
        .getOrCreate()
)

KAFKA_BOOTSTRAP_SERVERS = "broker:29092"
KAFKA_TOPIC = "redditcomments"
KAFKA_USERNAME = "user1"    # username của bạn
KAFKA_PASSWORD = "O39vfGtiuG"    # password của bạn

# read from kafka với SASL PLAINTEXT authentication
df = (
    spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .load()
)

parsed_df = df.withColumn("comment_json", F.from_json(df["value"].cast("string"), cmt_schema))

output_df = (
    parsed_df.select(
        "comment_json.id",
        "comment_json.name",
        "comment_json.author",
        "comment_json.body",
        "comment_json.subreddit",
        "comment_json.up_votes",
        "comment_json.down_votes",
        "comment_json.over_18",
        "comment_json.timestamp",
        "comment_json.permalink",
    )
    .withColumn("uuid", make_uuid())
    .withColumn("api_timestamp", F.from_unixtime(F.col("timestamp").cast(FloatType())))
    .withColumn("ingest_timestamp", F.current_timestamp())
    .drop("timestamp")
)

# add sentiment score and country detection
output_df = output_df.withColumn(
    'sentiment_score', sentiment_udf(output_df['body'])
).withColumn(
    'country', country_udf(output_df['body'])
)

# https://stackoverflow.com/questions/64922560/pyspark-and-kafka-set-are-gone-some-data-may-have-been-missed
# adding failOnDataLoss as the checkpoint change with kafka brokers going down
(
    output_df
        .writeStream
        .option("checkpointLocation", "/tmp/check_point/")
        .option("failOnDataLoss", "false")
        .format("org.apache.spark.sql.cassandra")
        .options(table="comments", keyspace="reddit")
        .start()
)

# adding moving averages in another df
summary_df = output_df.withWatermark("ingest_timestamp", "1 minute").groupBy("subreddit") \
    .agg(F.avg("sentiment_score").alias("sentiment_score_avg")) \
    .withColumn("uuid", make_uuid()) \
    .withColumn("ingest_timestamp", F.current_timestamp())

summary_df.writeStream.trigger(processingTime="5 seconds") \
    .foreachBatch(
        lambda batchDF, batchID: batchDF.write.format("org.apache.spark.sql.cassandra") \
            .option("checkpointLocation", "/tmp/check_point/") \
            .options(table="subreddit_sentiment_avg", keyspace="reddit") \
            .mode("append").save()
    ).outputMode("update").start()

# adding country sentiment aggregation
country_df = output_df.filter(F.col("country").isNotNull()) \
    .withWatermark("ingest_timestamp", "1 minute") \
    .groupBy("country") \
    .agg(F.avg("sentiment_score").alias("sentiment_score_avg")) \
    .withColumn("uuid", make_uuid()) \
    .withColumn("ingest_timestamp", F.current_timestamp())

country_df.writeStream.trigger(processingTime="5 seconds") \
    .foreachBatch(
        lambda batchDF, batchID: batchDF.write.format("org.apache.spark.sql.cassandra") \
            .option("checkpointLocation", "/tmp/check_point_country/") \
            .options(table="country_sentiment_avg", keyspace="reddit") \
            .mode("append").save()
    ).outputMode("update").start()

spark.streams.awaitAnyTermination()

