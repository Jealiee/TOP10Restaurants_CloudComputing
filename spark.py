from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count, desc, asc

spark = SparkSession.builder.appName("YelpRestaurantAnalytics").getOrCreate()

business_df = spark.read.json(
    "hdfs://hadoop-namenode:9820/user/hadoop/yelp/input/restaurant_business.json"
)

review_df = spark.read.json(
    "hdfs://hadoop-namenode:9820/user/hadoop/yelp/input/restaurant_reviews_1gb.json"
)

business_selected = business_df.select("business_id", "name")
review_selected = review_df.select("business_id", "stars")

joined_df = business_selected.join(review_selected, on="business_id", how="inner")

aggregated_df = joined_df.groupBy("business_id", "name").agg(
    avg("stars").alias("avg_rating"),
    count("stars").alias("num_reviews")
)

top10_df = aggregated_df.orderBy(
    desc("avg_rating"),
    desc("num_reviews"),
    asc("name"),
    asc("business_id")
).limit(10)

top10_df.show(truncate=False)

spark.stop()
