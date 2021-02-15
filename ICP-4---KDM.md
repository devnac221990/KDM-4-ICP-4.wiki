# Build the spark session by executing the source code and make sure you are able to run the code.

![Alt text](https://github.com/devnac221990/KDM-4-ICP-4/blob/main/Screenshots/1.JPG?raw=true)
![Alt text](https://github.com/devnac221990/KDM-4-ICP-4/blob/main/Screenshots/2.JPG?raw=true)
![Alt text](https://github.com/devnac221990/KDM-4-ICP-4/blob/main/Screenshots/3.JPG?raw=true)
![Alt text](https://github.com/devnac221990/KDM-4-ICP-4/blob/main/Screenshots/4.JPG?raw=true)
# Create a Spark project, to perform the data analysis on the given data.csv file:
# 1)Perform at least 3 transformations on data.csv file.

# Description:
1) The task was to perform three different transformations on the dataset provided in the lecture. 
2) The three transformation performed are as follows 
a) Groupby - the groupby transformation when called on a dataset of key and values pairs returns a dataset of key and seq value pairs
b) Sort - The sort transformation action when used on a dataset returns a dataset where the respective dataset will be transformed and sorted in ascending or descending order.
c) Orderby - Orderby action will return the dataset values in the order either ascending or descending order.

# Objective:
The objective was to perform three different transformations on the dataset using apache spark and Hadoop.

# Design and Implementation:
## 1) Groupby
The Groupby transformation is used to filter out the required attributes from a given data set, the order of elements although may not be same the unnecessary data can be filtered viewing only the particular set or group of data.
The code was designed to group the tenure attribute with the sum of total charges and show the result accordingly.

# Code Snippet:
from pyspark.sql import functions as F
df.groupBy("tenure").agg(F.sum("TotalCharges")).show()

+------+------------------+
|tenure| sum(TotalCharges)|
+------+------------------+
|     7| 54809.20000000001|
|    51|231617.00000000006|
|    15| 90158.60000000003|
|    54|          270935.4|
|    11| 64160.34999999998|
|    69|463223.94999999995|
|    29|126617.15000000002|
|    42|180685.94999999998|
|    64|         388536.85|
|     3| 34938.00000000001|
|    30|         151223.75|
|    34|152946.19999999998|
|    59|251270.10000000003|
|     8| 56923.04999999999|
|    22|122167.10000000003|
|    28|107741.64999999998|
|    16|           80233.0|
|    52|         279499.75|
|    35|         190918.95|
|     0|              null|
+------+------------------+
only showing top 20 rows

# Result Snapshot:
![Alt text](https://github.com/devnac221990/KDM-4-ICP-4/blob/main/Screenshots/7%20group%20by%20transformation.JPG?raw=true)

## 2) Sort by
The sort by command is used to sort the key and values pairs from a given dataset in ascending or descending order. 
To execute this transformation I created a data frame from the dataset consisting of customer ID, monthly charges and total charges, the numerical values can help in understanding the sorting function. After creating a data frame as shown below, the sorting transformation is applied

# Code Snippet:

- Creating a dataframe using the attributes and values from the provided dataset
simpleData = [("7590-VHVEG",29.85,29.85), \
              ("5575-GNVDE",56.95,1889.5),\
              ("3668-QPYBK",53.85,108.15), \
            ]
- The columns selected are customerID, Monthly charges, Total Charges
columns = ["customerID","MonthlyCharges","TotalCharges"]
df = spark.createDataFrame(data = simpleData, schema = columns)
df.printSchema()
df.show(truncate=False)
- Sorting of the values
df.sort(df.MonthlyCharges.asc(),df.customerID.asc()).show(truncate=False)
# Result Snippet:
- Dataframe created
root
 |-- customerID: string (nullable = true)
 |-- MonthlyCharges: double (nullable = true)
 |-- TotalCharges: double (nullable = true)

+----------+--------------+------------+
|customerID|MonthlyCharges|TotalCharges|
+----------+--------------+------------+
|7590-VHVEG|29.85         |29.85       |
|5575-GNVDE|56.95         |1889.5      |
|3668-QPYBK|53.85         |108.15      |
+----------+--------------+------------+
- Values are sorted in ascending order
+----------+--------------+------------+
|customerID|MonthlyCharges|TotalCharges|
+----------+--------------+------------+
|7590-VHVEG|29.85         |29.85       |
|3668-QPYBK|53.85         |108.15      |
|5575-GNVDE|56.95         |1889.5      |
+----------+--------------+------------+

# Result Snapshot:

![Alt text](https://github.com/devnac221990/KDM-4-ICP-4/blob/main/Screenshots/5%20transformation%20sort%20and%20order.JPG?raw=true)

## 3) Orderby

The order command is used to sort the key and values pairs from a given dataset in the respective order ascending or descending. 
To execute this transformation I created a data frame from the dataset consisting of customer ID, monthly charges and total charges, the numerical values can help in understanding the ordering function. After creating a data frame as shown below, the orderby transformation is applied

# Code Snippet:

- Creating a dataframe using the attributes and values from the provided dataset
simpleData = [("7590-VHVEG",29.85,29.85), \
              ("5575-GNVDE",56.95,1889.5),\
              ("3668-QPYBK",53.85,108.15), \
            ]
- The columns selected are customerID, Monthly charges, Total Charges
columns = ["customerID","MonthlyCharges","TotalCharges"]
df = spark.createDataFrame(data = simpleData, schema = columns)
df.printSchema()
df.show(truncate=False)
- using orderby to arrange the values
df.orderBy(df.MonthlyCharges.asc(),df.customerID.asc()).show(truncate=False)
# Result Snippet:
- Dataframe created
root
 |-- customerID: string (nullable = true)
 |-- MonthlyCharges: double (nullable = true)
 |-- TotalCharges: double (nullable = true)

+----------+--------------+------------+
|customerID|MonthlyCharges|TotalCharges|
+----------+--------------+------------+
|7590-VHVEG|29.85         |29.85       |
|5575-GNVDE|56.95         |1889.5      |
|3668-QPYBK|53.85         |108.15      |
+----------+--------------+------------+

- Ordered values
 
+----------+--------------+------------+
|customerID|MonthlyCharges|TotalCharges|
+----------+--------------+------------+
|7590-VHVEG|29.85         |29.85       |
|3668-QPYBK|53.85         |108.15      |
|5575-GNVDE|56.95         |1889.5      |
+----------+--------------+------------+

# Result Snapshot

![Alt text](https://github.com/devnac221990/KDM-4-ICP-4/blob/main/Screenshots/5%20transformation%20sort%20and%20order.JPG?raw=true)


# 2)Perform 3 actions on the data.csv file. 

# Description:
1) The task was to perform three different spark actions on the dataset provided in the lecture. 
2) The three actions performed are as follows 
a) Count - The count action performs the action of counting the total cells or the total values in an array, dataset etc depending on the input provided
b) Collect - Here the collect function is used to know the time taken to collect the data from the given dataset.  
c) Write - To save the file created and shows the success whether the newly created file is saved or not
d) Parallelize - parallelize() method is the SparkContext's parallelize method to create a parallelized collection. This allows Spark to distribute the data across multiple nodes, instead of depending on a single node to process the data
# Objective:
The objective was to perform three different actions on the dataset using apache spark and Hadoop.


# Design and Implementation:
## 1) Count
The count action is performed to count the respective number of elements in the dataset either cells or it can be values of a respective attribute. The count action is performed here to count the total number of cells in the dataset.
Using the count command we can see the result as follows:

# Code Snippet:

**df.count()**

# Result Snippet

**7043**

# Result Snapshot

![Alt text](https://github.com/devnac221990/KDM-4-ICP-4/blob/main/Screenshots/8%20action%20count.JPG?raw=true)

## 2) Write

The write action is performed to save the result obtained after performing the actions or transformations on the dataset or to save the file with another name. 
In the code the name of the file and the destination path is provided where to save the file. When I used the command i provided the google drive path to save the file and saved the file viewing the results.

# Code Snippet:

- The file name and the destination path is provided in the code
**df.write.csv("/content/drive/MyDrive/new_data1")**

# Result Snapshot

![Alt text](https://github.com/devnac221990/KDM-4-ICP-4/blob/main/Screenshots/11%20action%20write%20file%20result.JPG?raw=true)

## 3) Collect

The collect command is used to see the amount of time it takes to collect the data from the corresponding dataset. Using the below command the collect command is used to calculate the amount of time in seconds.

# Code Snippet
- Import time to run the collect command and determine the amount of time taken to collect the data
**from time import time**
**t0 = time()**
**all_raw_data = df.collect()**
**tt = time() - t0**
**print ("Data collected in {} seconds".format(round(tt,3)))**

# Result Snippet

**Data collected in 0.55 seconds**

# Result Snapshot

![Alt text](https://github.com/devnac221990/KDM-4-ICP-4/blob/main/Screenshots/9%20collect%20transformation.JPG?raw=true)

## 4) Parallelize

The parallelize() method is the SparkContext's parallelize method to create a parallelized collection. This allows Spark to distribute the data across multiple nodes, instead of depending on a single node to process the data.

# Code Snippet
-creating a schema structure datatype
schema = StructType(
    [
        StructField(name = "customerID", dataType= StringType(), nullable= True),
        StructField(name = "gender", dataType= StringType(), nullable= True),
        StructField(name = "Partner", dataType= StringType(), nullable= True),
    ]
)
rows = [
        Row("7590-VHVEG","Female","Yes"),
        Row("5575-GNVDE","Male","No"),
        Row("3668-QPYBK","Male","No"),
]
parallelizeRows = spark.sparkContext.parallelize(rows)
df = spark.createDataFrame(parallelizeRows,schema)
df.show()

# Result Snippet

+----------+------+-------+
|customerID|gender|Partner|
+----------+------+-------+
|7590-VHVEG|Female|    Yes|
|5575-GNVDE|  Male|     No|
|3668-QPYBK|  Male|     No|
+----------+------+-------+

# Result Snapshot

![Alt text](https://github.com/devnac221990/KDM-4-ICP-4/blob/main/Screenshots/6%20action%20parallelize.JPG?raw=true)


# Video Link: https://github.com/devnac221990/KDM-4-ICP-4/tree/main/video


# Conclusion 

i.	What you have learned from the ICP
The ICP helped me learn about the different types of operation performed on spark actions and transformations respectively. Also how to install spark and Hadoop on google colab helps in coding and performing the operations on the task easier.


ii.	What the challenge you have faced

The challenge I faced, in particular, was how to apply the transformations on the dataset which required importing the necessary libraries.
