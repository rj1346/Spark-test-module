from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.window import Window
import pyspark.sql.functions as F


spark = SparkSession.builder.appName("Read CSV").getOrCreate()
data = spark.read.csv("Datasets/loan_borowwer_data.csv", header=True)
data.show(5)

# Renaming columns to remove special characters and make them more readable
data_renamed = data.withColumnRenamed('credit.policy', 'credit_policy') \
                   .withColumnRenamed('int.rate', 'int_rate')\
                   .withColumnRenamed('log.annual.inc', 'log_annual_inc')\
                   .withColumnRenamed('days.with.cr.line', 'days_with_cr_line')\
                   .withColumnRenamed('revol.bal', 'revol_bal')\
                   .withColumnRenamed('revol.util', 'revol_util')\
                   .withColumnRenamed('inq.last.6mths', 'inq_last_6mths')\
                   .withColumnRenamed('delinq.2yrs', 'delinq_2yrs')\
                   .withColumnRenamed('pub.rec', 'pub_rec')\
                   .withColumnRenamed('not.fully.paid', 'not_fully_paid')

# Show the DataFrame with renamed columns
data_renamed.show(5)


#Subset of the dataframe
data_0 = data_renamed.select(['credit_policy','purpose'])
data_0.show(5)

# Data where 'purpose' column starts with 'd'
data_1 = data_0.filter(col('purpose').startswith('d'))
data_1.show(5)

#Data where 'purpose' column does not start with 'c'
data_3 = data_0.filter(~col('purpose').startswith('c'))
data_3.show(5)

# Using window functions to find duplicates based on 'purpose' column
window_spec = Window.partitionBy('purpose').orderBy(F.col('purpose'))
#window_spec = Window.partitionBy('purpose').orderBy(F.col('purpose').desc())

data_4 = data_0.withColumn('row_number', F.row_number().over(window_spec)).filter('row_number > 1')
data_4.show(5)

print("Total number of rows in the original DataFrame:", data_0.count())