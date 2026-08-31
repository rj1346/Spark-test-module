from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder.appName("ReadCSV").getOrCreate()

# Specify the path to your CSV file
file_path = "Datasets/breast-cancer-data.csv"

# Read the CSV file into a DataFrame
df = spark.read.csv(file_path, header=True, inferSchema=True)
df.show(5)

# Check the number of partitions
num_partitions = df.rdd.getNumPartitions()
print("Number of partitions:", num_partitions)

column_names = df.columns
print("Column Names:", column_names)

# Create 3 datasets from original DF
# DF0: DF having columns ['id', 'diagnosis']
# DF1: DF having columns ['id', 'texture_mean', 'area_mean', 'symmetry_mean', 'fractal_dimension_mean']
# DF2: DF having columms ['id', 'texture_se', 'area_se', 'symmetry_se', 'fractal_dimension_se']

selected_columns = ['id', 'diagnosis']
df_selected = df.select(selected_columns)
df_selected.show(5)

selected_columns_1 = ['id', 'texture_mean', 'area_mean', 'symmetry_mean', 'fractal_dimension_mean']
df_selected_1 = df.select(selected_columns_1)
df_selected_1.show(5)

selected_columns_2 = ['id', 'texture_se', 'area_se', 'symmetry_se', 'fractal_dimension_se']
df_selected_2 = df.select(selected_columns_2)
df_selected_2.show(5)

# Now we have 3 datasets. Enriching the dataset by using join, select, filter¶
# Perform joins between the DataFrames
df_joined = df_selected.join(df_selected_1, on='id', how='inner').join(df_selected_2, on='id', how='inner')

# Filter the joined dataset with the below conditions:
# diagnosis: M
# area_mean: between 1000 and 1200
# area_se: less than 50

# Define the conditions for filtering
conditions = ((col('diagnosis') == 'M') &
             (col('area_mean').between(1000, 1200)) &
            (col('area_se') < 50))

# Filter the joined DataFrame based on the conditions
df_filtered = df_joined.select(['id', 'diagnosis','area_mean', 'area_se']).filter(conditions)


# Show the first few rows of the filtered DataFrame
df_filtered.show(5)