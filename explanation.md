# How the Project Works — Technical Explanation

## Overview

This project uses the **Hadoop MapReduce** programming model to perform four analytics on a credit card transaction dataset in a single Mapper pass, avoiding the overhead of running separate jobs per analytic.

---

## 1. Data Flow — End to End

```
credit_card_transactions.csv (16 cols)
        │
        ▼  [Preprocessing]
cleaned_transactions.csv (5 cols)
        │
        ▼  [hdfs dfs -put]
HDFS: /inputaat/cleaned_transactions.csv
        │
        ▼  [Hadoop FileInputFormat splits file into blocks]
   ┌────┴────┐
 Map Task  Map Task  ...   (one per input split)
   └────┬────┘
        │  4 key-value pairs emitted per record
        ▼  [Shuffle & Sort — network transfer + merge-sort by key]
   ┌────┴────────────────┐
Job 1: AvgTxnReducer    Job 2: TopNReducer
   (AVG, MONTH, TYPE)        (TOPN)
        │                        │
        ▼                        ▼
 HDFS: /outputaat/      HDFS: /outputaat_topn/
```

---

## 2. Mapper — `AvgTxnMapper.java`

The Mapper reads the cleaned CSV one line at a time. For each valid row it emits **exactly 4 key-value pairs** using composite key prefixes:

| Prefix | Key | Value | Purpose |
|--------|-----|-------|---------|
| `AVG\|` | `AVG\|yearMonth\|accountType\|customerId` | `amount` | Average per customer/account/month |
| `TOPN\|` | `TOPN\|customerId` | `amount` | Top-N total spending |
| `MONTH\|` | `MONTH\|yearMonth` | `"1"` | Monthly transaction count |
| `TYPE\|` | `TYPE\|accountType` | `amount` | Per account-type aggregation |

**Header skip:** The first line (`customer_id,...`) is skipped using `line.startsWith("customer_id")`.  
**Guard:** Rows where `fields.length != 5` are silently discarded.

Since each of N records produces 4 pairs, the total intermediate data is **4N key-value pairs**.

---

## 3. Shuffle and Sort Phase (Hadoop-managed)

Hadoop automatically:
1. Partitions the 4N pairs across Reducer tasks by key hash
2. Transfers data over the network to the correct Reducer
3. Sorts all keys within each Reducer's partition

After this phase, each Reducer receives an iterator of values grouped under the same key — e.g., all `AVG|2024-02|Savings|CUST0039` entries arrive together at one Reducer.

---

## 4. Reducer 1 — `AvgTxnReducer.java`

Handles keys with prefixes `AVG|`, `MONTH|`, `TYPE|`. Uses `key.toString().startsWith(prefix)` to route:

### AVG — Average Transaction Amount
Iterates over all amounts for a `yearMonth|accountType|customerId` combination:

$$\text{Average} = \frac{\sum_{i=1}^{v} \text{amount}_i}{v}$$

Output: `2024-02|Savings|CUST0039  →  Average Transaction = 425.50`

### MONTH — Monthly Transaction Count
Sums the constant `"1"` values to count total transactions in a month.

Output: `2023-07  →  Total Transactions = 142`

### TYPE — Account Type Summary
In a single iteration, computes count, average, and total for Savings / Current accounts.

Output: `Current  →  Transactions=3180 | Average=3892.17 | Total=12377102.60`

---

## 5. Reducer 2 — `TopNReducer.java`

Handles only `TOPN|customerId` keys. Uses a **bounded `TreeMap<Double, String>`** (max size 5) to maintain the top 5 spenders in memory:

```
for each TOPN key:
    sum all amounts for that customer → total
    topMap.put(total, customerId)
    if topMap.size() > 5:
        topMap.remove(topMap.firstKey())   ← evict the lowest spender
```

The `TreeMap` sorts in ascending order, so `firstKey()` is always the minimum. Keeping size ≤ 5 ensures O(1) memory regardless of how many customers exist.

After all keys are processed, the overridden `cleanup()` method emits results in **descending** order using `topMap.descendingKeySet()`.

---

## 6. Driver — `MainDriver.java`

Configures and submits two sequential jobs:

| Setting | Job 1 | Job 2 |
|---------|-------|-------|
| Name | Bank Analytics | Top N Customers |
| Mapper | `AvgTxnMapper` | `AvgTxnMapper` |
| Reducer | `AvgTxnReducer` | `TopNReducer` |
| Input | `/inputaat/cleaned_transactions.csv` | same |
| Output | `/outputaat` | `/outputaat_topn` |

`job1.waitForCompletion(true)` blocks until Job 1 finishes before Job 2 is submitted.

---

## 7. Time Complexity

| Phase | Complexity | Reason |
|-------|-----------|--------|
| Map | O(N) | Constant work per record |
| Shuffle & Sort | O(N log N) | Merge-sort of 4N pairs — **dominant** |
| Reduce | O(N) | Linear scan of all values |
| **Overall** | **O(N log N)** | Bottleneck is Shuffle & Sort |

For network-bound scenarios (large key sizes or slow bandwidth B):

$$T_{\text{total}} = O\!\left(N \log N + \frac{N \cdot S}{B}\right)$$

---

## 8. Design Decisions

### Single-Pass Multi-Analytics
All four analytics share one Mapper pass. Without composite keys, 4 separate MapReduce jobs would each re-read the full dataset from HDFS — 4× the I/O cost. The prefix-routing approach reduces that to a single O(N) read.

### Bounded TreeMap for Top-N
A simple sort of all customers would require O(C log C) memory and time where C = distinct customers. The bounded TreeMap caps memory at O(5) = O(1) and processes each customer key in O(log 5) = O(1).

### Dual Validation
1. **Preprocessing**: removes bad rows before HDFS upload
2. **Mapper guard** (`fields.length != 5`): handles any residual malformed lines at runtime, preventing `ArrayIndexOutOfBoundsException` during the job

---

## 9. Key–Value Schema Summary

```
Mapper Input:   (byte_offset, "CUST0039,Savings,425.50,2024-02-03,2024-02")
                           ↓
Mapper Output:  ("AVG|2024-02|Savings|CUST0039",  "425.50")
                ("TOPN|CUST0039",                  "425.50")
                ("MONTH|2024-02",                  "1")
                ("TYPE|Savings",                   "425.50")
                           ↓  [Shuffle & Sort]
Reducer Input:  ("AVG|2024-02|Savings|CUST0039",  ["425.50", "389.50", ...])
                           ↓
Reducer Output: ("2024-02|Savings|CUST0039",  "Average Transaction = 407.50")
```
