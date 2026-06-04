from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count, desc, asc, lower, col
import os

spark = SparkSession.builder.appName("YelpRestaurantAnalytics").getOrCreate()

review_file = os.environ.get("REVIEW_FILE", "restaurant_reviews_1gb.json")
top_n = int(os.environ.get("TOP_N", "10"))
min_reviews = int(os.environ.get("MIN_REVIEWS", "10"))

business_df = spark.read.json(
    "hdfs://hadoop-namenode:9820/user/hadoop/yelp/input/restaurant_business.json"
)

review_df = spark.read.json(
    f"hdfs://hadoop-namenode:9820/user/hadoop/yelp/input/{review_file}"
)

business_selected = business_df \
    .filter(lower(col("categories")).contains("restaurants")) \
    .select("business_id", "name", "city", "state")

review_selected = review_df.select("business_id", "stars")

joined_df = business_selected.join(review_selected, on="business_id", how="inner")

aggregated_df = joined_df.groupBy("business_id", "name", "city", "state").agg(
    avg("stars").alias("avg_rating"),
    count("stars").alias("num_reviews")
)

filtered_df = aggregated_df.filter(col("num_reviews") >= min_reviews)

top10_df = filtered_df.orderBy(
    desc("avg_rating"),
    desc("num_reviews"),
    asc("name"),
    asc("business_id")
).limit(top_n)

top10_df.select(
    "business_id",
    "name",
    "city",
    "state",
    "avg_rating",
    "num_reviews"
).show(truncate=False)

spark.stop()
