from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, sum, count

# Step 1: Start SparkSession
spark = SparkSession.builder.appName("EmployeeETL").master("local[*]").getOrCreate()
print("Spark Started")

# Step 2: Prepare employee data and column names
data = [
    (1, "Atharva", "Sports Analyst", 50000),
    (2, "Shreya", "AI/ML", 70000),
    (3, "Kshitij", "HR", 80000),
    (4, "Sneha", "Finance", 45000),
    (5, "Rohan", "HR", 40000),
    (6, "Neha", "Finance", 55000)
]
columns = ["ID", "Name", "Role", "Salary"]

# Step 3: Create and display DataFrame
df = spark.createDataFrame(data, columns)
print("--- Original DataFrame ---")
df.show()

# Step 4: Schema & Transformations
print("--- Schema ---")
df.printSchema()

print("--- Select Name and Salary ---")
df.select("Name", "Salary").show()

print("--- Filter Salary > 45000 ---")
df.filter(df.Salary > 45000).show()

print("--- Order By Salary Descending ---")
df.orderBy("Salary", ascending=False).show()

print("--- Add 10% Bonus Column ---")
df.withColumn("Bonus", df.Salary * 0.10).show()

print("--- Distinct Records ---")
df.distinct().show()

# Step 5: GroupBy & Aggregations
print("--- Role-wise Salary Summary ---")
df.groupBy("Role").agg(
    count("ID").alias("Total_Employees"),
    avg("Salary").alias("Average_Salary"),
    sum("Salary").alias("Total_Salary")
).show()

spark.stop()
