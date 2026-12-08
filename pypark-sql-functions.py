from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, concat, substring, when, count, avg

# Create a Spark session
spark = SparkSession.builder.appName("FunctionExample").getOrCreate()

# Sample DataFrame
data = [("Alice", 25), ("Bob", 30), ("Charlie", 22)]
columns = ["name", "age"]
df = spark.createDataFrame(data, columns)

# Example of using functions
result = df.select(
    col("name"),
    col("age"),
    concat(col("name"), lit(" is "), col("age").cast("string").alias("age_str")).alias("info")
)

result.show()

# Sample DataFrame
data = [("Alice", 25), ("Bob", 30), ("Charlie", 22), ("David", None)]
columns = ["name", "age"]
df = spark.createDataFrame(data, columns)

# Mathematical Functions
# col: Returns a Column based on the given column name
# lit: Creates a Column of literal value

# Mathematical Functions
df_math = df.select(
    col("name"),
    col("age"),
    col("age") * 2,               # Multiply age by 2
    col("age") + 10               # Add 10 to age
)
df_math.show()


# String Functions:
# concat: Concatenates multiple columns into a single column.
# substring: Returns a substring of a column.
# trim: Removes leading and trailing spaces from a column.

# String Functions
df_string = df.select(
    col("name"),
    concat(col("name"), lit(" is "), col("age").cast("string").alias("age_str")).alias("info"),
    substring(col("name"), 1, 3).alias("short_name")  # Extract first 3 characters of name
)
df_string.show()


# Date and Time Functions:
# current_date: Returns the current date.
# current_timestamp: Returns the current timestamp.
# datediff: Returns the difference between two dates.

from pyspark.sql.functions import current_date, datediff
# Date and Time Functions
df_date = df.select(
    lit("2022-01-01").cast("date").alias("fixed_date"),
    current_date().alias("current_date"),
    datediff(current_date(), lit("2022-01-01")).alias("days_since_fixed_date")
)
df_date.show()


# Aggregate Functions:
# count: Returns the number of rows in a DataFrame.
# sum: Returns the sum of values in a column.
# avg: Returns the average of values in a column.
# min and max: Returns the minimum or maximum value in a column.

# Aggregate Functions
df_aggregate = df.agg(
    count("*").alias("total_rows"),
    avg("age").alias("average_age")
)
df_aggregate.show()


# Boolean Functions:
# when: Conditionally evaluates a column.
# isnull and isNotNull: Checks for null or non-null values.

# Boolean Functions
df_boolean = df.select(
    col("name"),
    col("age"),
    when(col("age").isNull(), "Unknown").otherwise("Known").alias("age_status")
)
df_boolean.show()

# Miscellaneous Functions:
# alias: Renames a column.
# cast: Converts a column to a different data type.
# coalesce: Returns the first non-null value among columns.

from pyspark.sql.functions import coalesce
# Miscellaneous Functions
df_misc = df.select(
    col("name"),
    col("age"),
    coalesce(col("age"), lit(0)).alias("age_with_default")  # Replace null age with 0
)
df_misc.show()


# Window Functions:
# row_number, rank, dense_rank: Assigns a unique number to each row within a partition.
# lag and lead: Accesses data from preceding or following rows in a window.

# Sample data
data = [("Alice", 100, "Math"),
        ("Bob", 150, "Math"),
        ("Charlie", 120, "English"),
        ("David", 180, "English"),
        ("Eva", 200, "Science"),
        ("Frank", 150, "Science")]
columns = ["name", "score", "subject"]

# Create a DataFrame
df = spark.createDataFrame(data, columns)
df.show()

sdf = df.groupBy("subject").avg("score").withColumnRenamed("avg(score)","avg_sub_score")
sdf.show()

from pyspark.sql.window import Window
from pyspark.sql.functions import col, row_number, rank, dense_rank, lag, lead

# Define a window specification
window_spec = Window.partitionBy(col("subject")).orderBy(col("score"))

# Add new columns using window functions
df_windowed = df.withColumn("row_number", row_number().over(window_spec)) \
                .withColumn("rank", rank().over(window_spec)) \
                .withColumn("dense_rank", dense_rank().over(window_spec)) \
                .withColumn("lag_score", coalesce(lag("score").over(window_spec), lit(0))) \
                .withColumn("lead_score", coalesce(lead("score").over(window_spec), lit(0)))

# Show the DataFrame with window function results
df_windowed.show()