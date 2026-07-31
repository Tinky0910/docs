---stg table we are just creating for the purpose not changing the main table directly
----scd 1 we will directly upadte the table from staging with out any keeping of old history.
update 
test_dataset.dim_customer d
set email = c.email
from test_dataset.stg_customer c
where d.customer_id = c.customer_id

----scd2 fisrt will close the active record to false in main table, then we will insert the data from stg table main table.
--so the main table will have both records before and after change.


-- this query is closing the current active record to false.
update test_dataset.dim_customer d
set is_current = false, end_date = current_date(),updated_at = current_timestamp()
from test_dataset.stg_customer c
where d.customer_id = c.customer_id


---- now we are inserting the the data from staging
INSERT INTO test_dataset.dim_customer (
    surrogate_key,
    customer_id,
    customer_name,
    city,
    email,
    start_date,
    end_date,
    is_current,
    created_at,
    updated_at
)
SELECT
    GENERATE_UUID(),
    S.customer_id,
    S.customer_name,
    S.city,
    S.email,
    CURRENT_DATE(),
    NULL,
    TRUE,
    CURRENT_TIMESTAMP(),
    CURRENT_TIMESTAMP()
FROM test_dataset.stg_customer S;


---how counts behave in bq
Function	Counts
COUNT(*)	All rows
COUNT(1)	All rows
COUNT(-1)	All rows
COUNT(column_name)	Only non-null values



---- when you create a table partition by column(suppose date)
Case 1 — Partitioned Table

In Google BigQuery

If you create:

PARTITION BY transaction_date

Physically BigQuery stores data like:

Partition 2026-09-10 → 50 rows
Partition 2026-09-11 → 50 rows

When you run:

SELECT *
FROM transactions
WHERE transaction_date = '2026-09-10';

👉 BigQuery reads ONLY the 2026-09-10 partition.

So yes — only those 50 rows are scanned.

🔥 Case 2 — NOT Partitioned

Now suppose table is created normally:

CREATE TABLE transactions (
  transaction_id STRING,
  transaction_date DATE,
  amount FLOAT64
);

No partition.

Internally BigQuery stores data in columnar blocks.

When you run:

WHERE transaction_date = '2026-09-10'

BigQuery:

1️⃣ Reads the transaction_date column
2️⃣ Scans all 100 rows
3️⃣ Applies filter
4️⃣ Returns 50 rows

⚠ Important Difference
Scenario	Rows Returned	Rows Scanned
Partitioned	50	50
Not Partitioned	50	100

Returned rows are same.

But scanned rows differ.

🔥 Why Does This Matter?

Because BigQuery charges based on:

👉 Bytes scanned, not rows returned.

If table is:

100 rows → no big difference

10 billion rows → HUGE difference


🔥 Very Important Concept

Partitioning is about:

👉 Reducing data scanned using time filtering.

Clustering is about:

👉 Reducing block scan inside partition.


🔥 1️⃣ How Clustering Works

BigQuery stores data in columnar blocks.

When you define:

CLUSTER BY customer_id

BigQuery:

Sorts data physically by customer_id

Stores similar values close together

Organizes data into storage blocks

🔎 Example

Table:

order_id	customer_id
1	C101
2	C102
3	C101
4	C103

Without clustering → data randomly stored.

With:

CLUSTER BY customer_id

Data gets arranged like:

Block 1 → C101, C101
Block 2 → C102
Block 3 → C103

Now if you run:

WHERE customer_id = 'C101'

BigQuery:

Skips blocks for C102, C103

Reads only relevant blocks

👉 This is called block pruning

🔥 Important Difference

Partition pruning = removes entire partitions
Cluster pruning = skips blocks inside partition

Partition is stronger.
Cluster is secondary optimization.

🔥 2️⃣ When Should You Use Clustering?

Use clustering when:

✅ Column is frequently filtered
✅ Column is used in JOIN
✅ Column has high cardinality
✅ Table is large

Example:

WHERE customer_id = 'C101'


bq architecture:
Compute is Dremel, a large multi-tenant cluster that executes SQL queries.

Dremel turns SQL queries into execution trees. The leaves of the tree are called slots and do the heavy lifting of reading data from storage and any necessary computation. The branches of the tree are ‘mixers’, which perform the aggregation.
Dremel dynamically apportions slots to queries on an as-needed basis, maintaining fairness for concurrent queries from multiple users. A single user can get thousands of slots to run their queries.
Storage is Colossus, Google’s global storage system.

BigQuery leverages the columnar storage format and compression algorithm to store data in Colossus, optimized for reading large amounts of structured data.
Colossus also handles replication, recovery (when disks crash) and distributed management (so there is no single point of failure). Colossus allows BigQuery users to scale to dozens of petabytes of data stored seamlessly, without paying the penalty of attaching much more expensive compute resources as in traditional data warehouses.
Compute and storage talk to each other through the petabit Jupiter network.

In between storage and compute is ‘shuffle’, which takes advantage of Google’s Jupiter network to move data extremely rapidly from one place to another.
BigQuery is orchestrated via Borg, Google’s precursor to Kubernetes.

The mixers and slots are all run by Borg, which allocates hardware resources.
There’s great emphasis at Google on continuously making these technologies better. BigQuery users get the benefit of continuous improvements in performance, durability, efficiency, and scalability, without downtime and upgrades associated with traditional technologies. If you’re interested in more details on BigQuery architecture, look at this article for a more complete topological map of BigQuery.



---broad cast join

A broadcast join in PySpark is a performance optimization technique where a small DataFrame is copied (broadcasted) to all worker nodes in a cluster to avoid the expensive shuffling of the larger DataFrame during a join operation. This results in significantly faster join operations, especially when joining a large fact table with a small dimension or lookup table

    
When to Use (and When Not to Use)
Criteria 	Use Broadcast Join	Avoid Broadcast Join
Relative Size	One DataFrame is significantly smaller than the other (e.g., small lookup table).	Both DataFrames are large.
Memory	The small DataFrame fits entirely into the memory of each executor node and the driver.	The DataFrame to be broadcasted is too large and would cause Out-Of-Memory (OOM) errors.
Performance	Significant performance gains due to elimination of costly data shuffling.	Can be slower or fail if used incorrectly.
    
----Automatic Broadcasting (AQE)
Spark also has a feature called Adaptive Query Execution (AQE) which can automatically convert a sort-merge join to a broadcast hash join at runtime if it detects that one side of the join is small enough after filtering or data skew handling. 

You can control this behavior with the following Spark configuration property: 
spark.sql.autoBroadcastJoinThreshold: Sets the maximum size (in bytes) for a table to be automatically broadcasted. The default is often 10 MB, but can be increased (e.g., to 200 MB or more, depending on cluster memory

----lazy evaluation
Lazy evaluation in PySpark is an optimization strategy where data transformations are not executed immediately when defined. Instead, Spark builds a logical execution plan (a Directed Acyclic Graph or DAG) and only runs the computations when an action (which triggers a result or data output) is called. 

How it Works
Transformations (Lazy): Operations like filter(), select(), map(), and groupBy() are recorded in the DAG as a sequence of steps, or "lineage graph". No actual data processing occurs at this stage.
Actions (Eager): Operations like count(), collect(), show(), or save() trigger the execution.
Optimization: When an action is invoked, Sparks Catalyst Optimizer analyzes the entire DAG, optimizes the workflow, and creates an efficient physical execution plan before running the code across the cluster. This allows Spark to combine multiple steps into one (operator fusion), remove unnecessary operations, and push filters down to the data source (predicate pushdown)

 ---transformation and actions

PySpark transformations (e.g., map, filter, groupBy) are lazy operations that create new, immutable DataFrames/RDDs from existing ones, building a DAG for optimization. Actions (e.g., show, count, collect) trigger the execution of these transformations and return results to the driver, making them eager   

Transformations create new DataFrames. They are classified into two types: 
Narrow Transformations: Operations where input partitions map to only one output partition (no shuffling). Examples: map(), filter(), flatMap(), union().
Wide Transformations: Operations that require data shuffling between partitions. Examples: groupByKey(), reduceByKey(), join(), sortByKey()

Common DataFrame Transformations:
select(): Selects columns.
filter() / where(): Filters rows.
groupBy(): Groups data.
join(): Joins dataframes.
withColumn(): Adds or updates columns.
distinct() / dropDuplicates(): Removes duplicates. 

PySpark Actions
Actions force the computation of the transformations. 
LinkedIn
LinkedIn
Common Actions:
show(): Displays the first 
 rows.
count(): Returns the number of rows.
collect(): Returns all data as a local list to the driver.
take(n): Returns the first 
 rows.
saveAsTextFile() / write(): Saves data to storage.
reduce(): Aggregates element

----Comparison with Other Joins
Feature 	Broadcast Hash Join	Shuffle Hash Join	Sort-Merge Join
Best For	One small table (<10MB)	Medium tables	Two large tables
Shuffle	None	High	High
Memory	High (on one side)	High (hash table)	Low (streams data)
Stability	Risk of OOM	Risk of OOM	Very High (spills to disk)


-----data skew
👉 Data skew happens when:

Some keys have disproportionately large amount of data compared to others

🧠 Example
Orders Table
customer_id	orders
1	10
2	12
999	10,00,000 ❗

👉 customer_id = 999 has huge data
👉 Others are small

💥 Problem in JOIN
SELECT *
FROM orders o
JOIN customers c
ON o.customer_id = c.id;

👉 During execution:

Data is distributed across workers
One worker gets customer_id = 999

💥 That worker:

Takes much longer
Becomes bottleneck

👉 This is called:

Skewed join

❌ Effects
Slow query
Uneven resource usage
Sometimes query failure
🔥 How to Identify Skew

👉 Look for:

One partition taking very long
Uneven stage execution
Large shuffle size
✅ How to Handle Data Skew
🥇 1. Salting (Most Important)

👉 Add randomness to spread data

Example
SELECT 
  customer_id,
  MOD(ABS(FARM_FINGERPRINT(customer_id)), 10) AS salt
FROM orders;

👉 Join using both:

ON o.customer_id = c.id AND o.salt = c.salt

✔️ Distributes heavy key across nodes

🥈 2. Separate Heavy Keys

👉 Identify heavy keys

SELECT customer_id, COUNT(*)
FROM orders
GROUP BY customer_id
ORDER BY COUNT(*) DESC;

👉 Handle separately:

-- small keys
WHERE customer_id != 999

UNION ALL

-- heavy key separately
WHERE customer_id = 999
🥉 3. Broadcast Join

👉 If one table is small:

✔️ Send small table to all nodes
✔️ Avoid shuffle

🏅 4. Pre-Aggregation

👉 Reduce data before join

SELECT customer_id, SUM(amount)
FROM orders
GROUP BY customer_id;

✔️ Less skew impact

🏅 5. Filtering

👉 Remove unnecessary data early

🎯 Interview Answer (Perfect)

“Data skew occurs when certain keys have disproportionately large data, causing uneven distribution during joins and leading to performance issues. I handle it using techniques like salting, isolating heavy keys, pre-aggregation, and broadcast joins.”

⚡ Real-World Insight

👉 Very common in:

E-commerce (popular users/products)
Banking (VIP customers)
Logs (hot partitions)


🔥 What is Shuffling?

👉 Shuffling = redistribution of data across nodes

Data moves across the network so that related data comes together for processing.

🧠 Simple Definition

👉 When data is rearranged based on a key, it’s called shuffling.

📦 Example
Orders Table
order_id	customer_id	amount
1	1	100
2	2	200
3	1	150
🎯 Query
SELECT customer_id, SUM(amount)
FROM orders
GROUP BY customer_id;
🔄 What Happens Internally
Step 1: Data is spread across nodes
Node 1	Node 2
(1,100)	(2,200)
(1,150)	
Step 2: Shuffle happens

👉 All rows with same customer_id must go to same node

Node A	Node B
(1,100), (1,150)	(2,200)

👉 This movement = shuffling

🔥 Where Shuffling Happens

👉 Anytime data needs regrouping:

JOIN
GROUP BY
DISTINCT
ORDER BY
💥 Why Shuffling is Expensive

👉 Because:

Data moves over network ❌
Disk I/O happens ❌
Slower processing ❌
⚠️ Example in JOIN
SELECT *
FROM orders o
JOIN customers c
ON o.customer_id = c.id;

👉 Data must be shuffled so same keys meet

🔥 Why It’s Important

👉 Poor handling of shuffle =

❌ Slow queries
❌ High cost
❌ Skew issues

✅ How to Reduce Shuffle
🥇 Filter Early

👉 Reduce data before shuffle

🥈 Use Partitioning

👉 Pre-organize data

🥉 Clustering

👉 Keep similar keys together

🏅 Broadcast Join

👉 Avoid shuffle if one table is small

🏅 Salting

👉 Handle skew during shuffle

🧠 Real Insight

👉 In distributed systems:

“Computation is cheap, data movement is expensive”

👉 Shuffle = data movement

🎯 Interview Answer (Perfect)

“Shuffling is the process of redistributing data across nodes based on a key, typically required for operations like joins and aggregations. It is expensive because it involves network and disk I/O, so optimizing queries to minimize shuffle is critical for performance.”

------sftp to gcs-----------------------------------
Ways to load data from SFTP → GCS
1. Using gsutil + SFTP client (basic/manual)
Download from SFTP using tools like scp / sftp
Then upload to GCS using gsutil cp

Flow:

SFTP → Local machine → GCS

Pros:

Simple
Good for one-time or small files

Cons:

Not scalable
Manual / semi-automated
2. Using Python script (Paramiko + GCS client)
Use Paramiko to connect SFTP
Upload directly to GCS using Google Cloud Storage Client Library

Flow:

SFTP → Python (stream/download) → GCS

Pros:

Fully automated
Can handle logic (filters, incremental loads)

Cons:

Needs code + maintenance
3. Using Cloud Composer (Best for pipelines)
Use Airflow DAG
Operators:
SFTP Hook / Sensor
GCS upload

Flow:

SFTP → Airflow DAG → GCS

Pros:

Production-grade
Scheduling, retries, monitoring
You already have DAG experience → strong fit

Cons:

Slight setup overhead
4. Using Storage Transfer Service (Managed solution)
Native GCP service supports SFTP → GCS transfer
No code required

Flow:

SFTP → Storage Transfer Service → GCS

Pros:

Fully managed
Scalable
Handles retries, failures automatically
Secure & recommended by Google

Cons:

Less flexible for custom transformations
5. Using VM / Compute Engine cron job
Run script on Compute Engine
Use cron scheduler

Flow:

SFTP → VM → GCS

Pros:

Control over environment

Cons:

Infra management overhead
Not ideal vs managed services
6. Using third-party ETL tools
Tools like:
Apache NiFi
Talend

Pros:

Drag-and-drop pipelines

Cons:

Licensing / complexity
✅ Best Approach (Real-world recommendation)

For your experience level (Data Engineer + Airflow + GCP):

👉 Best Option:

Storage Transfer Service → if simple file movement
Cloud Composer (Airflow DAG) → if part of ETL pipeline
🔥 Practical Decision Guide
Scenario	Best Choice
One-time load	gsutil + scp
Daily batch files	Storage Transfer Service
Complex pipeline (validation, transform)	Cloud Composer
Custom logic (filter, rename, incremental)	Python
⚡ What interviewers expect

If this is an interview question, a strong answer is:

“There are multiple ways like gsutil with SFTP, Python scripts using Paramiko, Cloud Composer DAGs, Compute Engine cron jobs, and GCP Storage Transfer Service. For production-grade pipelines, I prefer Storage Transfer Service for simple ingestion due to its scalability and reliability, and Cloud Composer when orchestration and transformation logic is required.”

.

🔥 When to Use View vs Materialized View
🧠 1. Use View (Logical View)

👉 Use a view when:

✅ Data must always be real-time
Dashboards needing latest data
Streaming/near real-time tables
✅ Query is simple
Basic joins, filters
No heavy aggregation
✅ Data changes very frequently
Constant updates
Materialized view refresh may lag
✅ You want abstraction / reuse
Hide complex SQL
Standardize logic
📦 Example Use Case

👉 Reporting layer:

SELECT *
FROM sales_view
WHERE region = 'India';

👉 Always reflects latest data ✔️

🧠 2. Use Materialized View

👉 Use a materialized view when:

✅ Heavy aggregation queries
SELECT customer_id, SUM(amount)
FROM sales
GROUP BY customer_id;

👉 Expensive → precompute it ✔️

✅ Same query runs repeatedly
Dashboards
BI tools (Tableau, Looker)
✅ Large datasets
TB-level tables
Need performance optimization
✅ Cost optimization
Avoid scanning full table every time
📦 Example Use Case

👉 Daily dashboard:

Total sales per customer
Frequently queried

✔️ Materialized view → fast + cheap

⚖️ Quick Decision Table
Scenario	Use
Need latest data always	View
Heavy aggregation	Materialized View
Large table, repeated queries	Materialized View
Simple abstraction	View
Performance critical	Materialized View
🔥 Real-World Example
❌ Using View (Slow)
SELECT customer_id, SUM(amount)
FROM huge_sales_table
GROUP BY customer_id;

👉 Runs every time ❌

✅ Using Materialized View

👉 Precomputed once

✔️ Query becomes fast
✔️ Cost reduced

⚠️ Important Trade-Off
Factor	View	Materialized View
Freshness	Real-time	Slight delay
Performance	Slower	Faster
🎯 Interview-Perfect Answer

“I use views when I need real-time data or simple query abstraction, and materialized views when dealing with large datasets and repeated heavy aggregations to improve performance and reduce cost.”

⚡ Bonus (Impress Interviewer)

Add this:

“Materialized views are especially useful for BI dashboards where the same aggregation is queried frequently.”

🧪 Next Question (High Probability)

👉 What are the limitations of materialized views in BigQuery?

(This is where many candidates struggle—answer carefully)

Standard View vs. Materialized View
While a standard view is just a saved query, some databases support Materialized Views. 
Standard View: Stores only the query. It re-runs the query every time it is accessed.
Materialized View: Stores both the query and the results physically on disk. This is much faster for complex calculations but can become "stale" until it is refreshed. 
DbVisualizer
DbVisualizer
 +4

Feature	Materialized View	Table
Refresh	Automatic	Manual
Incremental	Yes	Needs custom logic
Maintenance	Low	High
Flexibility	Limited	High
Use case	Simple aggregations	Complex pipelines
🎯 Interview-Perfect Answer

“While we can create a table with the same SQL, materialized views provide automatic and incremental refresh with minimal operational overhead. They are ideal for simple, frequently queried aggregations, whereas tables are preferred for complex transformations and when full control over refresh logic is required.”

🧠 Important Insight

👉 You don’t control incremental logic directly
👉 BigQuery optimizer decides it

🎯 Interview-Perfect Answer

“BigQuery tracks changes in the base table, typically at the partition or append level, and during refresh it recomputes only the affected data instead of the entire dataset. This works best for simple aggregation queries on append-only data.”

🔥 Question

👉 If data is UPDATED (not inserted), will incremental refresh still work?

❌ Short Answer

👉 No — in most cases, incremental refresh will NOT work properly

🧠 Why?

Materialized views in Google BigQuery are optimized for:

✅ Append-only data (new rows added)

----------spark optimization--------------
🔥 Spark Optimization Techniques (Detailed)

Using Apache Spark

🥇 1. Reduce Shuffle (MOST IMPORTANT)
🧠 What is Shuffle?

👉 Data movement across executors (network + disk)

❌ Problem
df.groupBy("customer_id").sum()

👉 Requires shuffle → slow

✅ How to Optimize
✔️ Filter Early
df.filter("date = '2026-04-20'")

👉 Reduces data BEFORE shuffle

✔️ Select Only Needed Columns
df.select("customer_id", "amount")

👉 Less data moved

🔥 Insight

“Less data before shuffle = faster job”

🥈 2. Repartition vs Coalesce
🔹 Repartition
df.repartition(100, "customer_id")
✔️ Use when:
Need EVEN distribution
Before JOIN / GROUP BY
❗ Internally:
Causes shuffle
🔹 Coalesce
df.coalesce(10)
✔️ Use when:
Reducing partitions
Writing output
❗ No full shuffle
⚖️ Difference
Feature	Repartition	Coalesce
Shuffle	Yes	No (minimal)
Use case	Balance data	Reduce partitions
🥉 3. Broadcast Join (VERY IMPORTANT)
🧠 Problem
df1.join(df2, "id")

👉 Both tables shuffled ❌

✅ Solution
from pyspark.sql.functions import broadcast

df1.join(broadcast(df2), "id")
🔥 How It Works

👉 Small table (df2) is:

Sent to all executors
No shuffle needed
✔️ When to Use
One table is small (< ~10-100 MB)
❌ When NOT to Use
Both tables large → memory issue
🏅 4. Caching / Persistence
🧠 Problem
df1 = df.filter(...)
df1.count()
df1.groupBy().sum()

👉 df1 recomputed twice ❌

✅ Solution
df1.cache()
🔥 How It Works

👉 Stores data in memory
👉 Avoid recomputation

⚠️ Use Carefully

❌ Too much caching → memory overflow

🏅 5. Handle Data Skew
🧠 Problem
One partition has huge data
One task takes very long
✅ Solutions
✔️ Salting (Advanced)

Add random distribution

✔️ Repartition on key
df.repartition("customer_id")
✔️ Broadcast join (if possible)
🏅 6. Optimize File Handling
❌ Problem: Small Files

👉 Thousands of small files → slow

✅ Solution
df.coalesce(10)

👉 Combine files

✔️ Best Practice
Use 128MB–1GB file size
🏅 7. Use Efficient File Formats
❌ CSV / JSON
Row-based
Slow
✅ Parquet / ORC
Columnar
Compressed
Faster
spark.read.parquet("data/")
🔥 Benefits

✔️ Predicate pushdown
✔️ Less I/O

🏅 8. Predicate Pushdown
🧠 What is it?

👉 Filter applied at storage level

Example
df.filter("date = '2026-04-20'")

👉 Only required data read ✔️

❌ Bad
df.filter("year(date) = 2026")

👉 Full scan ❌

🏅 9. Partitioning Strategy
🧠 Problem

Wrong partitions → slow

✅ Solution
spark.conf.set("spark.sql.shuffle.partitions", 200)
✔️ Rule of Thumb
Too low → slow
Too high → overhead
🏅 10. Avoid Wide Transformations
❌ Wide transformations
GROUP BY
JOIN

👉 Cause shuffle

✅ Narrow transformations
filter
map

👉 Faster

🏅 11. Avoid collect()
❌ Problem
df.collect()

👉 Brings all data to driver ❌

✅ Use
df.show()
df.take(10)
🧠 Real-World Optimization Flow
Check Spark UI
Identify shuffle / skew
Reduce data early
Optimize joins
Tune partitions
🎯 Interview Answer (Perfect)

“To optimize Spark jobs, I reduce shuffle by filtering early and selecting necessary columns, use repartitioning for even data distribution, leverage broadcast joins for small tables, cache intermediate results, and use efficient formats like Parquet with proper partitioning strategies.”

⚡ Pro Insight

👉 Biggest impact:

Reduce shuffle
Handle skew
Broadcast joins

--narrow and wide 
In Apache Spark, transformations create new DataFrames/RDDs from existing ones. Narrow transformations (e.g., map(), filter(), union()) are efficient operations where each input partition contributes to only one output partition, requiring no data shuffling. Wide transformations (e.g., groupBy(), join(), repartition()) require shuffling, where data is redistributed across nodes, creating new stages in the DAG, making them costlier and slower.

--new stage by wide
“Wide transformations create a new stage because they require shuffling data across partitions. Spark must complete all prior tasks and redistribute data before proceeding, which introduces a stage boundary.”


----cache() and persist()
🎯 Interview-Perfect Answer

“cache() is a shorthand for persist with MEMORY_ONLY storage level, while persist allows specifying different storage levels like memory and disk. I use cache for small datasets and persist when I need more control over storage or when data may not fit entirely in memory.”

⚡ Bonus (Impress Interviewer)

Add this:

“Both cache and persist are lazy and require an action to materialize.”
In Apache Spark, both cache() and persist() are optimization techniques used to store intermediate results of a DataFrame, Dataset, or RDD in memory or on disk. This prevents Spark from recomputing the entire lineage of transformations every time an action is called on the same data

Use cache() for quick, general-purpose reuse when your dataset fits comfortably in memory and you want a simple shorthand.
Use persist() when dealing with large datasets that might exceed RAM, or when you need to optimize for space using serialization (SER) to avoid Out-Of-Memory (OOM) errors. 

---What is the difference between repartition and partitionBy while writing data?
🔥 Combined Usage (Very Important)
df.repartition(100, "customer_id") \
  .write.partitionBy("date") \
  .parquet("data/")

👉 Here:

repartition → execution optimization
partitionBy → storage optimization

problems

🎯 Interview-Perfect Answer

“repartition is used to redistribute data across partitions during processing to optimize performance and involves a shuffle, whereas partitionBy is used while writing data to physically organize it into directory partitions for efficient querying.”

⚡ Bonus (Impress Interviewer)

Add:

“I often combine repartition before partitionBy to control file sizes and avoid small file problems.”

--👉 What is the small file problem in Spark and how do you fix it?
🎯 Interview-Perfect Answer

“The small file problem occurs when a dataset is split into too many small files, leading to high overhead in reading and processing. I handle it by reducing partitions using coalesce, controlling file sizes, and performing compaction jobs to merge small files.”

⚡ Bonus (Impress Interviewer)

Add this:

“Maintaining optimal file size improves both Spark processing and downstream query engines like BigQuery or Hive.”

🎯 Interview-Perfect Answer

“I use coalesce when I only need to reduce the number of output files without reshuffling data, as it is more efficient. I use repartition when data is unevenly distributed or skewed, since it performs a full shuffle to balance partitions, though at a higher cost.”

⚡ Pro Insight

👉 Rule of thumb:

coalesce → performance optimization
repartition → correctness + balance
🎯 Interview-Perfect Answer

“In real-time pipelines, I use repartition before joins or aggregations to evenly distribute data and handle skew, and use coalesce before writing data to reduce the number of output files and avoid the small file problem.”

⚡ Pro Insight (Very Important)

👉 Most real pipelines use both together
---------👉 Why is coalesce preferred over repartition for reducing files?-------
🎯 Interview-Perfect Answer

“Coalesce is preferred over repartition for reducing files because it avoids full shuffle and minimizes data movement, making it more efficient. Repartition performs a full shuffle, which is unnecessary when the goal is simply to reduce the number of output files.”

⚡ Bonus (Impress Interviewer)

Add this:

“I use repartition only when I need balanced partitions, such as before joins, and coalesce when optimizing output file sizes.”



----------data modeling----------
🔥 What is Data Modeling?

👉 In simple terms:

Designing how data is structured, stored, and related for efficient querying and analysis.

🧠 Why It Matters
Faster queries
Better reporting
Scalable pipelines
Clean business logic
🔥 Types of Data Models
🥇 1. OLTP (Transactional)

👉 Used in apps (real-time systems)

Feature	Description
Structure	Highly normalized
Use case	Insert/update
Example	Banking app
🥈 2. OLAP (Analytical)

👉 Used in data warehouses like Google BigQuery

Feature	Description
Structure	Denormalized
Use case	Reporting
Example	Sales dashboard
🔥 Core Concepts
🧠 1. Fact Table

👉 Stores measurable data

📦 Example: sales_fact
order_id	product_id	customer_id	amount	date

👉 Contains:

Metrics (amount, quantity)
Foreign keys
🧠 2. Dimension Table

👉 Stores descriptive data

📦 Example: customer_dim
customer_id	name	city	segment
🔥 Rule

👉 Fact = numbers
👉 Dimension = context

🔥 Star Schema (MOST IMPORTANT)
🧠 Structure

👉 One fact table connected to multiple dimensions

📊 Example
        customer_dim
              |
product_dim — sales_fact — date_dim
              |
         store_dim
✅ Benefits

✔️ Simple
✔️ Fast joins
✔️ Easy querying

🔥 Snowflake Schema
🧠 Structure

👉 Dimension tables are normalized

Example
customer_dim → city_dim → country_dim
❗ Drawbacks

❌ More joins
❌ Slower queries

⚖️ Star vs Snowflake
Feature	Star	Snowflake
Complexity	Low	High
Performance	Fast	Slower
Joins	Fewer	More
Use case	Analytics	Storage optimization
🔥 Slowly Changing Dimensions (SCD)

👉 Tracks changes in dimension data

🥇 SCD Type 1

👉 Overwrite old data

Example
customer_id	city
1	Bangalore

👉 Updated → Chennai
👉 Old data lost ❌

✔️ Use Case
No history needed
🥈 SCD Type 2 (VERY IMPORTANT)

👉 Maintain history

Example
id	city	start_date	end_date	current_flag
1	Bangalore	2024	2025	N
1	Chennai	2025	NULL	Y
✔️ Benefits

✔️ Full history
✔️ Time-based analysis

🥉 SCD Type 3

👉 Store limited history (previous value)

Example
id	current_city	previous_city
🔥 Fact Table Types
1. Transactional Fact

👉 One row per transaction

2. Aggregated Fact

👉 Precomputed summaries

3. Snapshot Fact

👉 Daily/monthly snapshot

🔥 Types of Loads
🟢 Full Load

👉 Replace entire data

🟡 Incremental Load

👉 Load only new/changed data

🔴 CDC (Change Data Capture)

👉 Track insert/update/delete

🔥 Real-World Example
🧾 E-commerce System
Fact Table

sales_fact

| order_id | product_id | customer_id | amount | date |

Dimensions
customer_dim
product_dim
date_dim

👉 Query:

SELECT c.city, SUM(f.amount)
FROM sales_fact f
JOIN customer_dim c ON f.customer_id = c.customer_id
GROUP BY c.city;
🎯 Interview-Perfect Answer

“In data modeling, I design fact and dimension tables using star schema for analytical workloads. I use SCD Type 2 to maintain historical data and optimize performance by balancing normalization and denormalization based on query patterns.”

⚡ Pro Insight

👉 In BigQuery:

Prefer denormalized/star schema
Avoid too many joins
-------🎯 Interview-Perfect Answer  factless tables-------

“A factless fact table is a fact table without numeric measures, used to track events or relationships between dimensions, such as attendance or product promotions.”

🔥 Types of Factless Fact Tables
🥇 Event Tracking

👉 Records events

Login
Attendance
Clicks
ex:🧾 Requirement

👉 Track:

Which product is under promotion
Fact Table: promotion_fact
product_id	promo_id	date
P1	PR1	2026-04-20
P2	PR1	2026-04-20

👉 No sales amount
👉 Just relationship ✔️

-------fact vs dimnesions--------
A fact table stores measurable metrics like sales amount or quantity and contains foreign keys to dimension tables, while a dimension table stores descriptive attributes like customer name or product category. For example, a sales_fact table contains amount and customer_id, while customer_dim contains customer details like name and city.


-----col------
🔍 What col() Actually Does

👉 Converts string → Spark Column

"salary"  ❌ (just a string)
col("salary")  ✅ (Spark column expression)
🧠 Why It’s Important
🥇 1. Enables Column Operations
col("salary") + 1000

👉 You can perform transformations

🥈 2. Safe & Error-Free
df.filter("salary > 50000")  # works but string-based
df.filter(col("salary") > 50000)  # safer

👉 Avoids SQL parsing issues

🥉 3. Required for Complex Logic
df.filter((col("salary") > 50000) & (col("dept") == "IT"))

👉 Impossible cleanly with raw strings

🏅 4. Works with Functions
from pyspark.sql.functions import when

df.withColumn("flag", when(col("salary") > 50000, "HIGH"))
🏅 5. Avoids Column Name Issues

👉 If column has:

spaces
special characters
col("employee salary")

✔️ Works safely

⚖️ String vs col()
Method	Pros	Cons
"salary > 50000"	Simple	Error-prone
col("salary") > 50000	Safe, flexible	Slightly longer
🔥 Real-World Insight

👉 In production pipelines:

✔️ Always prefer col()
❌ Avoid string-based filters

🎯 Interview-Perfect Answer

“We use col() to convert column names into Spark column objects, which allows us to perform transformations and build expressions safely. It is preferred over string expressions because it is more robust and less error-prone, especially for complex conditions.”

⚡ Bonus (Impress Interviewer)

Add this:

“Using col() avoids runtime SQL parsing errors and improves code readability in complex pipelines.”

---add column------
✅ Correct Answer
from pyspark.sql.functions import col, when

df = df.withColumn(
    "salary_category",
    when(col("salary") > 50000, "HIGH").otherwise("LOW")
)
🔥 What This Does
col("salary") > 50000 → condition
when(..., "HIGH") → if true
otherwise("LOW") → else
📦 Example Output
id	name	salary	salary_category
1	A	60000	HIGH
2	B	40000	LOW
⚡ Pro Tip

👉 Multiple conditions:

when(col("salary") > 80000, "VERY_HIGH") \
.when(col("salary") > 50000, "HIGH") \
.otherwise("LOW")
🎯 Interview-Perfect Answer

“I use withColumn along with when and otherwise functions to create conditional columns, using col() for column expressions.”

----highest slary for department------
from pyspark.sql.window import Window
from pyspark.sql.functions import col, row_number

window_spec = Window.partitionBy("dept_id").orderBy(col("salary").desc())

df_result = df.withColumn("rn", row_number().over(window_spec)) \
              .filter(col("rn") == 1) \
              .drop("rn")

🥇 When you need expressions
orderBy(col("salary").desc())

👉 .desc() works only on Column object
👉 Not on string ❌

❌ This will fail
df.orderBy("salary".desc())

👉 Because "salary" is just a Python string

----👉 Remove duplicates but keep latest record per id

id	name	updated_at
1	A	2024-01-01
1	A	2024-02-01

from pyspark.sql.window import Window
from pyspark.sql.functions import col, row_number

window_spec = Window.partitionBy("id").orderBy(col("updated_at").desc())

df_result = df.withColumn("rn", row_number().over(window_spec)) \
              .filter(col("rn") == 1) \
              .drop("rn")
----optimization--------
Next Question (Q7 – VERY IMPORTANT)

👉 
Join Optimization

👉 You have:

large_df → 10GB
small_df → 10MB


from pyspark.sql.functions import broadcast

df = large_df.join(
    broadcast(small_df),
    on="id",
    how="inner"
)

In broadcast join, ‘local’ means each executor processes its own partition of the large dataset and joins it with the broadcasted small dataset in memory. The large dataset is not shuffled or moved; only the small dataset is distributed across executors.”


“In a broadcast join, the large DataFrame is distributed across nodes in partitions, while the small DataFrame is fully copied to each executor.”


--------both tables are large------
“If both tables are large, Spark performs a shuffle join where data from both tables is redistributed across partitions based on the join key. This ensures matching keys are in the same partition for local joins. Since shuffle is expensive, I optimize it using repartitioning and handling skew where necessary.”

df1 = df1.repartition("id")
df2 = df2.repartition("id")

df = df1.join(df2, "id")
Reduces shuffle imbalance

----How do you handle data skew in Spark?
How to Handle Data Skew
🥇 1. Salting (MOST IMPORTANT)
🧠 Idea

👉 Break skewed key into multiple smaller keys

📦 Before
customer_id = 999 → all data in one partition ❌
✅ After Salting
999_1, 999_2, 999_3, ... → distributed ✔️
💻 Code
from pyspark.sql.functions import col, rand, concat, lit

# Add salt to large table
df1 = df1.withColumn("salt", (rand() * 10).cast("int")) \
         .withColumn("join_key", concat(col("customer_id"), lit("_"), col("salt")))

# Expand small table
from pyspark.sql.functions import explode, array

df2 = df2.withColumn("salt", explode(array([lit(i) for i in range(10)]))) \
         .withColumn("join_key", concat(col("customer_id"), lit("_"), col("salt")))

# Join
df = df1.join(df2, "join_key")
🎯 Why It Works
Spreads heavy key across partitions
Avoids hotspot
🥈 2. Broadcast Join (If Possible)

👉 If one table is small:

from pyspark.sql.functions import broadcast

df.join(broadcast(small_df), "id")

✔️ Avoids shuffle
✔️ Skew disappears

🥉 3. Repartition by Key
df.repartition("customer_id")

👉 Helps but:
❗ Not enough if skew is extreme

🏅 4. Skew Join Optimization (Spark 3+)
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")

👉 Spark automatically:

Splits skewed partitions
🏅 5. Filter Skewed Keys Separately
🧠 Idea

👉 Process heavy key separately

df_skew = df.filter(col("customer_id") == 999)
df_normal = df.filter(col("customer_id") != 999)

# Handle separately, then union
⚖️ Summary
Method	When to Use
Salting	Severe skew
Broadcast	One table small
Repartition	Mild skew
AQE skew join	Spark 3+
Separate processing	Extreme skew
🎯 Interview-Perfect Answer

“Data skew occurs when certain keys have disproportionately large data, causing uneven partition processing. I handle it using techniques like salting to distribute skewed keys, broadcast joins when possible, repartitioning, and enabling adaptive skew join optimization in Spark.”

⚡ Pro Insight (Very Important)

👉 Most real pipelines use:

✔️ Broadcast (if possible)
✔️ Else salting



---------bq struct array types refer below link
https://medium.com/orange-business/mastering-semi-structured-data-in-bigquery-json-vs-structs-arrays-fce63b86b819 refer this one