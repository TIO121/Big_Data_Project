# Team notebooks: file-by-file guide and execution notes

## Overview

These **three original notebooks were supplied by the teammate** and copied into `notebooks/` **without edits**, so their cells, explanations, and recorded outputs are preserved. They use the real NVIDIA `nvidia/Privasis-USA` **corpus** (`id`, `record`, `record_tags`) and are the broad research experiments in the team paper. They are **not** the same workflow as the simplified JSONL benchmark in `src/`.

**Run order:** Main experiments → Follow-up Experiments → Hadoop vs Spark. Each notebook is designed to run top-to-bottom in its own kernel. They share ideas and some paths, but do not share Python variables between kernels.

## `notebooks/Main experiments.ipynb` — main experiment

**Purpose:** Compare sequential scikit-learn and parallel Spark MLlib classifiers on privacy-sensitive synthetic documents, and measure AES-GCM-256 versus hybrid AES-GCM/RSA encryption. Also explores other distributed learning methods and full-corpus scaling.

**How it works (in notebook order):**
1. Installs cloud-notebook packages and prints CPU/RAM/software environment.
2. Configures small samples of **2,000, 10,000, and 50,000 records**, a fixed random seed, five frequent **single-tag** classes, and an 80/20 train/test split.
3. Loads the real Privasis-USA corpus through Hugging Face; creates text (`record`) and label (`record_tags`) columns, then initializes Spark.
4. Encrypts the text while keeping its label available. AES-GCM protects content; hybrid RSA wraps the AES key. Validates decrypted text is identical and measures sequential-Python and Spark-UDF paths.
5. Fits scikit-learn TF-IDF + logistic regression with grid search and a Spark MLlib tokenization/TF-IDF + logistic regression cross-validation pipeline. Also tests a Spark random forest, partition-level ensemble, and custom gradient descent.
6. Saves model results, combined encryption/training tables, LaTeX tables, and figures under `results/`.
7. **Section 12** downloads the full corpus to `/tmp/big/privasis_full.parquet` if needed, uses Spark Parquet directly for approximately 100K/250K/500K/full filtered samples, times encryption/Parquet storage/decryption plus Spark model training, and saves `results/bigdata_results.csv` and a LaTeX table.

**Outputs / limitations:** The notebook includes previous execution output; that is **not evidence it ran on your current machine**. Some small-sample work collects data into pandas, so it must fit in memory. In the scale-up, random Spark sampling produces approximate, not exact, requested record counts. Its storage measurements use Parquet, unlike the simplified JSONL script.

## `notebooks/Follow-up Experiments.ipynb` — comparison corrections

**Purpose:** Improve validity of the first notebook's ML comparisons, particularly split consistency and majority-label baselines.

**How it works:**
1. Sets seed 42, a 20% test fraction, preselected scikit-learn/Spark regularization values, and data sizes 100K/250K/500K/full.
2. Reads or downloads `/tmp/big/privasis_full.parquet`; creates disk-backed datasets with a **fixed train/test split**. Includes both the 16-category first-tag task and a five-category single-tag task.
3. Computes majority-class baselines and trains a Spark classifier on the full five-category set.
4. Evaluates NumPy versus Spark gradient descent on identical features and labels (with accuracy/F1 metrics).
5. Stops Spark before running scikit-learn training in a **separate Python process** to reduce memory contention; logs success/failure and resource use.
6. Exports `results_fixes/` CSV and LaTeX tables and figures.

**Critical caution:** `RERUN_SPARK_16=False` uses a **hard-coded `PREV_SPARK_16` table from earlier experiments**, not freshly computed Spark results. The notebook itself warns that the 16-class scikit-learn and Spark rows may come from **different samples** even when sizes match. Clearly label this or rerun Spark on the aligned splits. Its worker script imports Unix-only `resource`, so run it under WSL2/Linux rather than native Windows Python.

## `notebooks/Hadoop vs Spark.ipynb` — processing engine comparison

**Purpose:** Compare Hadoop Streaming and Spark using the **same text inputs**, with plaintext, AES-GCM, and hybrid RSA-wrapped AES key; then compare iterative gradient descent.

**How it works:**
1. Attempts to download Hadoop 3.4.1 to `/opt/hadoop-3.4.1` and configure Java for local mode; runs a simple Streaming smoke test.
2. Writes temporary Python mapper/reducer scripts into `/tmp/hd` for encryption and aggregation. The shared records are tab-separated lines with JSON-encoded text so input remains one record per line.
3. Loads Privasis-USA Parquet, chooses the first tag, filters very rare categories, and produces shared text inputs at about 100K/250K/500K/full sizes.
4. Runs Hadoop and Spark one-pass aggregation on plaintext; checks category totals for equality. Repeats encrypted/decrypted workflows for AES and hybrid, recording encryption/storage and decryption/aggregation times.
5. Runs logistic regression gradient descent using NumPy (sequential), Spark, and Hadoop with identical starting features, saving time/accuracy comparisons.
6. Saves tables/plots in `results_hadoop/`, including `tableH_hadoop_vs_spark_encryption.csv` and `tableI_iterative_gd.csv`.

**Critical caution:** Hadoop here is in **local (single-machine) mode**, not a multi-node HDFS cluster. Installing packages and writing under `/opt` may require administrator permissions, and Hadoop setup may need modification for your WSL image. The notebook creates scripts dynamically that are **not the same files** as the separate root `hadoop/mapper.py` and `hadoop/reducer.py`. Its embedded output is historical, not a fresh test.

## What the standalone files still do

`src/prepare_data.py`, `src/crypto.py`, `src/spark_job.py`, `src/benchmark.py`, `src/classify.py`, `src/plots.py`, `hadoop/mapper.py`, and `hadoop/reducer.py` implement a **simpler, repeatable one-pass document-statistics demonstration**. It uses JSONL, not the notebook Parquet/ML training pipeline. See [FILE_GUIDE.md](FILE_GUIDE.md). Do not claim the standalone script reproduces classification or iterative gradient descent tables.

## Running on the Windows PC

1. Use VS Code's WSL extension to open the repo in Ubuntu. Check `python3 --version`, `java -version`, and `free -h`.
2. Create a virtual environment (`python3 -m venv .venv`, `source .venv/bin/activate`) and run `python -m pip install -r requirements.txt`.
3. Register the notebook kernel: `python -m ipykernel install --user --name privasis-benchmark --display-name "Privasis Benchmark"`.
4. In VS Code open each `.ipynb` and choose `Privasis Benchmark`. Run **small sections first**; they download GB of data and large training runs can require substantial RAM/time/disk.
5. On a WSL PC replace cloud-only `!pip install` with installation in the terminal if needed. Check all paths (`/tmp/big`, `/tmp/hd`, `/opt/hadoop-3.4.1`) and Hadoop Java/version requirements **before** running the installation cell.
6. Run the offline checks from the repo root: `python -m pytest -q`. For notebook structural checks: `python -m pytest -q tests/test_notebooks.py`.
7. Inspect `results/`, `results_fixes/` and `results_hadoop/` after running. Preserve the measured CSV/LaTeX/plots for your paper and GitHub; do not upload raw Parquet files, encrypted corpora, keys, or machine-specific caches.

## Results/claim checklist

- An **existing output cell** proves only that the uploaded notebook **previously** produced that output, not that today's PC run succeeded.
- The source paper's older transaction-data methodology must be corrected to **Privasis-USA** and **text classification/document aggregation**, consistent with these notebooks.
- Do not mix the one-pass script's Base64/JSONL overhead with the notebook's compressed-Parquet overhead or compare different record selections as identical splits.
- Record CPU, RAM, Spark/Hadoop/Java/Python versions, size and label-selection rule, trial count, and measured outputs.
- In the follow-up notebook distinguish **reused results** (`PREV_SPARK_16`) from actual executions and warn about non-identical samples.
- No software benchmark has been rerun in this chat environment; only offline static checks and basic program tests are available here.
