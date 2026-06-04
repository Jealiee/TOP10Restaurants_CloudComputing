Yelp Restaurant Analytics Platform
Project description

The goal of this project is to analyze restaurant data from the Yelp dataset using distributed processing technologies. We implemented the same analytics workflow using both Hadoop MapReduce and Apache Spark and compared their performance.

The dataset is stored in HDFS and contains information about restaurants and customer reviews. The final result of the analysis is a ranking of the Top 10 restaurants based on average rating and number of reviews.

Dataset

The project uses two files:

restaurant_business.json (~59 MB)
restaurant_reviews_1gb.json (~1.1 GB)

The files are stored in HDFS under:

/user/hadoop/yelp/input/

The smaller review file was used only during testing, while the 1 GB dataset was used for the final experiments.

Hadoop implementation

The Hadoop solution consists of two MapReduce jobs.

Job 1

The first job reads restaurant and review data, joins them using the business_id field, and computes:

average rating
number of reviews

for each restaurant.

Job 2

The second job receives the aggregated restaurant statistics and produces the global Top 10 ranking.

Restaurants are sorted by:

average rating (descending)
review count (descending)
restaurant name (ascending)
business id (ascending)
Spark implementation

The same workflow was implemented using Spark DataFrames.

Main operations:

read JSON files
join datasets
group by restaurant
calculate average rating and review count
sort restaurants
return Top 10 results
REST API

The analytics functions are exposed through a Flask REST server.

Available endpoints:

POST /jobs/hadoop

POST /jobs/spark

GET /jobs/<job_id>/status

GET /jobs/<job_id>/results

GET /jobs/<job_id>/stats

GET /compare

Docker

The REST server runs inside a Docker container.

Build:

docker build -t yelp-rest .

Run:

docker run -d
--user 1000:1000
--add-host hadoop-namenode:10.1.1.139
-v /opt/hadoop:/opt/hadoop
-v /usr/lib/jvm/java-8-openjdk-amd64:/usr/lib/jvm/java-8-openjdk-amd64
-e HADOOP_HOME=/opt/hadoop
-e HADOOP_USER_NAME=hadoop
-p 5002:5000
yelp-rest

Experimental results

Final tests were performed using the 1 GB dataset.

Framework	Time (s)	Memory (MB)	CPU (%)
Hadoop	53.15	1011.41	126.76
Spark	67.20	615.49	129.43

Both implementations produced exactly the same Top 10 ranking.
