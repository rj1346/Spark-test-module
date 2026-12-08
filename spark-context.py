# Q. Word Count in Spark

from pyspark import SparkContext

# Initialize Spark
sc = SparkContext("local", "WordCount")

# Read the text file
lines = sc.parallelize(["My name is Ranveer. I live in Dallas. My nationality is Indian."])

# Split lines into words
words = lines.flatMap(lambda line: line.split(r' '))

word_list = words.collect()
print(word_list)

# Map each word to a tuple (word, 1)
word_counts = words.map(lambda word: (word, 1))

word_counts_list = word_counts.collect()
print(word_counts_list)

# Reduce by key (word) to count occurrences
word_count = word_counts.reduceByKey(lambda a, b: a + b)

# Collect the results and display
result = word_count.collect()

# Display the word count
for (word, count) in result:
    print(f"{word}: {count}")


# Input string
lines = "My name is Ranveer. I live in Dallas. My nationality is Indian."

# Split lines into words and calculate word lengths
word_lengths_per_line = sc.parallelize(lines.split()).map(lambda word: len(word))

# Calculate the total length of all words
total_word_length = word_lengths_per_line.reduce(lambda x, y: x + y)

# Print the total length of all words
print("Total length of all words:", total_word_length)

lines = sc.textFile("Datasets/sample.txt")

# Tokenize lines into words and count the total number of words
total_word_count = lines.flatMap(lambda line: line.split(" ")).count()

# Display the total word count
print("Total Word Count:", total_word_count)

lines = sc.textFile("Datasets/sample.txt")

# Use the map transformation to split lines into words and calculate word lengths
word_lengths_per_line = lines.flatMap(lambda line: line.split()).map(lambda word: len(word))

# Use the reduce transformation to sum up the lengths of words
total_word_length = word_lengths_per_line.reduce(lambda x, y: x + y)

# Print the total length of all words
print("Total length of all words:", total_word_length)

lines = sc.textFile("Datasets/sample.txt")

words = lines.flatMap(lambda line: line.split(" "))

# Count the occurrences of each word
word_counts = words.countByValue()

# Display the results
for word, count in word_counts.items():
    print(f"{word}: {count}")

# Stop the SparkContext
# sc.stop()