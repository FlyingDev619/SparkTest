from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .master("local[4]") \
    .appName("LocalParallelProcessing") \
    .getOrCreate()

data = list(range(1, 1000001))

rdd = spark.sparkContext.parallelize(data, 4)

result = rdd.map(lambda x: x * 2).sum()

print(result)