from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count, desc

spark = SparkSession.builder.appName("YelpRestaurantAnalytics").getOrCreate()

### Join ###
# Change paths later to where they are on VM
business_df = spark.read.json("restaurant_business.json")
review_df = spark.read.json("restaurant_reviews_1gb.json")

business_selected = business_df.select("business_id", "name")

review_selected = review_df.select("business_id", "stars")

joined_df = business_selected.join(review_selected, on="business_id", how="inner")

### Aggregate ###
aggregated_df = joined_df.groupBy("business_id", "name").agg(
    avg("stars").alias("avg_rating"), count("stars").alias("num_reviews")
)

top10_df = aggregated_df.orderBy(desc("avg_rating"), desc("num_reviews")).limit(10)

top10_df.show(truncate=False)

spark.stop()
