1. What are we specifically trying to solve?
   Kloud Kart has two years of historical e-commerce data, but its current processing approach is struggling.

The business problem is that Nana needs reliable evidence to decide whether promotions are actually generating worthwhile results.

There are four connected problems:
Problem What we need to solve
Data is messy and comes from different platform formats Build a reliable process to inspect, validate and standardise it.
Pandas runs out of memory on the full history Establish whether Spark is justified at current and projected volumes.
Promotion performance is disputed Calculate promotion results using comparable ordinary periods.
Finance corrections need accountability Preserve original and corrected values so changes can be traced.
The overall objective: Build a reliable, repeatable historical data pipeline that turns Kloud Kart's raw data into trustworthy, queryable Iceberg tables.

It must also support a full rebuild in under 20 minutes and a one-month reprocess in under 3 minutes, within the lab's resource limits. 2. The main implementation files
These are the files that will contain the actual working solution. The names below are a proposed structure; we should only create them when their responsibilities are clear.
A. work/jobs/ - the main processing jobs

These files perform the actual data engineering work.
File What it implements
00_inspect_source_schemas.py Inspects the structure of raw Parquet files.
01_profile_source_data.py Measures source records, missing values, duplicates and anomalies.
02_build_curated_tables.py Cleans and standardises raw events, orders and product data.
03_apply_finance_corrections.py Applies Finance corrections while preserving traceability.
04_build_promotion_performance.py Calculates promotion performance against comparable ordinary periods.
05_reprocess_month.py Reprocesses a selected month without rebuilding the full history.
06_maintain_iceberg_tables.py Performs Iceberg maintenance, such as compaction and snapshot expiry.
B. work/common/ - reusable components

Shared logic used by the processing jobs.
File Responsibility
config.py Reads configuration and environment settings.
schemas.py Defines explicit source and output schemas.
export_contract.py Detects unexpected changes in source exports.
validation.py Checks data quality and business rules.
reconciliation.py Accounts for accepted, duplicate, rejected and quarantined records.
run_logging.py Records job runs, status, timings and errors.
C. work/tests/ - prove the implementation works
File group What it tests
Schema tests Unexpected source schema changes are detected.
Cleaning tests Invalid and duplicate records are handled correctly.
Correction tests Finance corrections preserve the required history.
Promotion tests Calculations produce the expected results.
Reprocessing tests Monthly results agree with a full rebuild.
Recovery tests Failed runs can be recovered safely.
D. work/sql/ - business queries

This contains SQL used to query the curated Iceberg tables and investigate promotion performance. We can also use it to demonstrate that the output is genuinely queryable. 3. How the implementation fits together
Here is the actual flow we are building:
Raw Kloud Kart data

Clickstream · Orders · Products · Finance corrections
Inspect and validate

Schemas · Data quality · Source reconciliation
PySpark processing

Clean · Standardise · Deduplicate · Apply corrections
Curated Iceberg tables

Reliable, queryable historical data
Business outputs

Promotion comparisons · Finance traceability · Monthly reprocessing 4. What should the reviewer be able to run?
The most important implementation is not a collection of disconnected scripts. It is a working pipeline with a clear entry point.

I recommend that we eventually have:

- One main command to build the complete historical dataset.
- One command to reprocess a particular month.
- One command to maintain the Iceberg tables.
- Tests that demonstrate the results are correct.
  The supplied generator, Docker Compose configuration and other instructor-provided files remain separate. We should not modify them unless the brief permits it.

5. The key distinction
   We are not simply trying to write Spark code.

We are trying to demonstrate that:

1. The raw data can be transformed into trustworthy historical records.
2. Finance can trace corrections.
3. Nana can compare promotion performance fairly.
4. The pipeline can process current and larger workloads within measured resource limits.
5. Failed runs and changing source exports do not silently corrupt the results.
   Our immediate task remains Stage 1: understand the raw data schemas. We should not create all the implementation files before we know the actual source structures.

One useful principle to keep in mind: jobs/ contains the actions, common/ contains reusable logic, and tests/ proves the actions work.

remember not to use generic knowlegde, use the sloppiness check as a guide and also make sure that the code is simple and not complex.
