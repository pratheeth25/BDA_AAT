# Credit Card Transaction Analytics — Hadoop MapReduce

A multi-analytic Hadoop MapReduce project that processes Indian credit card transaction data to compute four analytics in two sequential jobs.

---

## Project Structure

```
bdaaat/
├── AvgTxnMapper.java          # Mapper: emits 4 key types per transaction
├── AvgTxnReducer.java         # Reducer for AVG, MONTH, TYPE analytics
├── TopNReducer.java           # Reducer for Top-5 highest spending customers
├── MainDriver.java            # Configures and submits both MapReduce jobs
├── run.sh                     # Shell script to compile, package, and run
├── credit_card_transactions.csv   # Raw dataset (16 columns)
├── cleaned_transactions.csv       # Preprocessed dataset (5 columns)
├── images/                    # Architecture and output screenshots
│   ├── 4.2.png
│   ├── output1.png
│   └── output2.png
└── report.tex                 # LaTeX report (compile with pdfLaTeX)
```

---

## Prerequisites

- Apache Hadoop installed and configured in **pseudo-distributed mode**
- Java JDK 8 or higher
- Hadoop environment variables set (`HADOOP_HOME`, `PATH`)
- Hadoop services running (HDFS + YARN)

---

## Dataset

| File | Columns | Description |
|------|---------|-------------|
| `credit_card_transactions.csv` | 16 | Raw transaction data |
| `cleaned_transactions.csv` | 5 | Preprocessed: `customer_id`, `account_type`, `amount`, `date`, `year_month` |

---

## How to Run

### Option 1 — Automated (recommended)

```bash
cd ~/bda-aat
chmod +x run.sh
./run.sh
```

The script handles everything: starting Hadoop, compiling Java, packaging the JAR, uploading to HDFS, running both jobs, and printing results.

### Option 2 — Manual Step-by-Step

**1. Start Hadoop services**
```bash
start-dfs.sh
start-yarn.sh
```

**2. Compile Java source files**
```bash
javac -classpath `hadoop classpath` -d . \
    AvgTxnMapper.java \
    AvgTxnReducer.java \
    TopNReducer.java \
    MainDriver.java
```

**3. Package into a JAR**
```bash
jar -cvf bankanalytics.jar *.class
```

**4. Upload input to HDFS**
```bash
hdfs dfs -rm -r -f /inputaat /outputaat /outputaat_topn
hdfs dfs -mkdir /inputaat
hdfs dfs -put cleaned_transactions.csv /inputaat
```

**5. Run the MapReduce jobs**
```bash
hadoop jar bankanalytics.jar MainDriver \
    /inputaat/cleaned_transactions.csv \
    /outputaat \
    /outputaat_topn
```

**6. View results**
```bash
# Job 1: AVG, MONTH, TYPE results
hdfs dfs -cat /outputaat/part-r-00000

# Job 2: Top-5 customers
hdfs dfs -cat /outputaat_topn/part-r-00000
```

---

## Expected Output

**Job 1** (`/outputaat/part-r-00000`):
```
2024-02|Savings|CUST0039     Average Transaction = 425.50
2023-07     Total Transactions = 142
Current    Transactions=3180 | Average=3892.17 | Total=12377102.60
```

**Job 2** (`/outputaat_topn/part-r-00000`):
```
===== TOP 5 HIGHEST SPENDING CUSTOMERS =====
CUST0074    Total Spending = 98234.50
CUST0012    Total Spending = 76891.00
...
```

---

## Analytics Produced

| # | Analytic | Output Key Format |
|---|----------|------------------|
| 1 | Average transaction amount per customer/account/month | `yearMonth\|accountType\|customerId` |
| 2 | Monthly transaction count | `yearMonth` |
| 3 | Account type summary (count, avg, total) | `Savings` / `Current` |
| 4 | Top-5 highest spending customers | Customer ID + total |


