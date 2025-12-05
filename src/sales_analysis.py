from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# STEP 1: Create Spark session
spark = SparkSession.builder \
    .appName("RetailSalesAnalysis") \
    .getOrCreate()

# STEP 2: Load CSV file
df = spark.read.csv("../data/sales.csv", header=True, inferSchema=True)
print("Initial Data:")
df.show()

# STEP 3: Add total_value column
df = df.withColumn("total_value", col("quantity") * col("price"))

# STEP 4: Register as SQL table
df.createOrReplaceTempView("sales")

# STEP 5: Total revenue
total_revenue = spark.sql("""
    SELECT SUM(total_value) AS total_revenue
    FROM sales
""")
total_revenue.show()

# STEP 6: Revenue by category
category_revenue = spark.sql("""
    SELECT category, SUM(total_value) AS revenue
    FROM sales
    GROUP BY category
    ORDER BY revenue DESC
""")
category_revenue.show()

# STEP 7: Save output
category_revenue.write.mode("overwrite").csv("../output/category_revenue")

# Stop Spark
spark.stop()

