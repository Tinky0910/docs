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
