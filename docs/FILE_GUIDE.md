# File-by-file guide — Spark Encryption Benchmark

## 1. What this project actually studies

The source is **NVIDIA Privasis-USA**, not our earlier placeholder financial transaction dataset. Its main `corpus.parquet` includes an `id`, a list of `record_tags`, and a document `record` with synthetic privacy-sensitive text. We select the **first tag** as a simple, repeatable category label; each document contributes **one category** in our aggregation.

We compare three data-handling methods: (1) original plaintext, (2) record-level AES-256-GCM encryption, and (3) the same AES encryption with the AES key wrapped in RSA-OAEP. After decrypting where necessary, the program counts documents, characters and words by category. These are **one-pass text workloads**, not ML training. Spark and Hadoop should produce **identical category totals**; only runtime and storage cost should change. An optional separate script explores document classification.

### Overall sequence

1. Download `corpus.parquet` from the Hugging Face dataset and read it in batches.
2. Convert source records into smaller/larger deterministic JSONL files containing `id`, `category`, and `text`.
3. For each dataset size, trial, and encryption mode, optionally encrypt every JSONL line with authenticated AES-GCM; for hybrid mode also wrap/unwrap the data key with RSA.
4. Verify **every record** decrypts back to the original before timing the processing engine.
5. Run category-count, character-count and word-count aggregation with Spark or Hadoop Streaming.
6. Verify each result exactly matches the plaintext baseline, and save measured times and sizes.
7. Create summary tables and performance graphs from the measurements.

## 2. Folder map

```text
Privasis-Spark-Hadoop-Benchmark/
├── README.md                 # Quick start and scope
├── requirements.txt          # Python package versions
├── .gitignore                # Exclude multi-GB data, secrets, caches, generated CSV
├── src/
│   ├── __init__.py           # Enables python -m src.<script>
│   ├── prepare_data.py       # Download/transform real Privasis Parquet
│   ├── crypto.py             # AES and hybrid encryption helpers
│   ├── spark_job.py          # Spark one-pass aggregate
│   ├── benchmark.py          # Drive all tests and record results
│   ├── classify.py           # Optional scikit-learn/Spark document classifier
│   └── plots.py              # Make figures and summary CSV
├── hadoop/
│   ├── mapper.py             # Hadoop Streaming per-record computation
│   └── reducer.py            # Hadoop Streaming category totals
├── tests/
│   └── test_core.py          # Offline logic and cryptographic correctness checks
├── docs/
│   ├── FILE_GUIDE.md         # This explanation
│   ├── METHODOLOGY_NOTES.md  # What can be claimed in the paper
│   └── SUBMISSION_CHECKLIST.md
├── data/                     # Large data; excluded from git
│   ├── raw/
│   ├── prepared/
│   └── encrypted/
├── results/                  # Generated measurements, not invented numbers
│   └── graphs/
└── figures/                  # Optional copied figures for paper
```

## 3. What each file does

### `README.md`
**Purpose:** Gives the project research question, platform setup, commands in the correct order, and limitations.
**How it works:** Not executable. Team members follow the commands to create their environment and run the same experiments.

### `requirements.txt`
**Purpose:** Documents the dependencies: PySpark (distributed API), PyArrow (reading Parquet in batches), Hugging Face Hub (dataset download), cryptography (AES-GCM/RSA), pandas/matplotlib (graphs), scikit-learn (optional ML), and pytest (tests).
**How it works:** `python -m pip install -r requirements.txt` installs them in the active environment. Record installed versions using `python -m pip freeze` for the paper.

### `.gitignore`
**Purpose:** Prevent large raw/encrypted datasets, virtual environments, and secret keys from being committed.
**How it works:** Git skips matching files during `git add`. Be aware `.gitignore` cannot undo a file already tracked.

### `src/__init__.py`
**Purpose:** Tells Python that `src` is a package.
**How it works:** Enables commands such as `python -m src.prepare_data` from the project root.

### `src/prepare_data.py`
**Purpose:** Gets the **official** `corpus.parquet` and creates deterministic, increasing-size input samples.
**Inputs:** Official Parquet columns (`id`, `record_tags`, `record`); `--sizes` and `--out` arguments.
**How it works:** If the Parquet file is absent, Hugging Face Hub downloads it. PyArrow reads batches so it does not load everything at once. The script selects the first tag or `unknown`, renames the source `record` field to `text`, saves one JSON object per line, and writes a `manifest.json` with source row count. Each file holds the first N records, so smaller samples are nested in larger ones.
**Outputs:** `data/prepared/privasis_N.jsonl`, `data/prepared/manifest.json`.
**Why:** Ensures Spark and Hadoop see the **same actual records**.

### `src/crypto.py`
**Purpose:** Provides encryption and integrity checks independent of Spark/Hadoop.
**Key functions:** `new_key` creates a random 256-bit key; `encrypt_line` generates a unique nonce and produces Base64-encoded nonce/ciphertext/tag; `decrypt_line` verifies the authentication tag and returns the original; `wrap_key`/`unwrap_key` protect a data key using RSA-2048/OAEP; `encrypt_file` handles whole JSONL files record by record; `verify_file` checks every record against the original.
**Outputs:** Encrypted `.enc` files and a timing value. Failed authentication raises an exception instead of producing incorrect plaintext.
**Note:** Record-level Base64 text is for a simple, comparable benchmark; this is not Spark's native Parquet column encryption.

### `src/spark_job.py`
**Purpose:** Defines the Spark **processing** step for plaintext and encrypted inputs.
**How it works:** `run_spark` loads the file with a Spark RDD. `mapPartitions` calls `summarize_partition`: each worker decrypts if necessary, parses JSON, and counts documents, characters and whitespace-separated words per category. `reduceByKey` combines totals, then `collect` forces execution. The wall clock starts before reading and ends after collection. Spark startup is outside this processing timer.
**Outputs:** `(processing_seconds, {category: (documents, characters, words)})`.

### `src/benchmark.py`
**Purpose:** The experiment controller. **Run this file to collect results.**
**Inputs:** prepared dataset sizes, number of trials, threads, Spark/Hadoop choice and optional Hadoop Streaming JAR path.
**How it works:** Starts one local Spark context, then loops through each dataset size, repeat, and encryption method. Generates new AES keys, runs record-level encryption, optionally wraps the AES key with RSA, verifies decryption, and calls Spark and/or Hadoop. A mismatch in category totals stops the experiment. Adds each result row to the CSV as it finishes.
**Outputs:** `results/benchmark.csv`, `data/encrypted/*.enc`, and (for Hadoop) per-run output folders.
**Measurement:** `total_s = encryption_s + key_wrap_s + processing_s`. In encrypted Spark processing, decryption is included **inside processing_s**, not separately timed. For plaintext, encryption time is zero. `throughput_mb_s = original_input_MB / total_s`.
**Important:** These measurements are NOT identical to all tables in the uploaded report, which separately time some storing/reading and machine-learning stages. Explain this when discussing reproduction.

### `hadoop/mapper.py`
**Purpose:** Executes the same text-statistics logic as Spark's per-record mapping.
**How it works:** Hadoop Streaming passes input lines via stdin. The mapper optionally decrypts the line, reads JSON, and prints tab-separated category, `1`, character count and word count. Hadoop sorts mapper output by category.
**Output:** Lines resembling `finance\t1\t1300\t210`.
**Security note:** The local class demonstration passes a key in an environment variable. It is not a secure production key distribution scheme.

### `hadoop/reducer.py`
**Purpose:** Adds mapper totals for each category.
**How it works:** Reads sorted lines from stdin and sums document, character and word counts for the current category. Prints one category total per line. Does not encrypt or decrypt data itself.

### `src/classify.py` (optional)
**Purpose:** Adds a simple document classification task similar in theme to the report's scikit-learn/Spark MLlib experiments.
**How it works:** Reads prepared JSONL, uses a fixed 80/20 index split, trains a TF-IDF/logistic regression classifier in scikit-learn or a tokenization/HashingTF/IDF/logistic regression pipeline in Spark, and records accuracy and training seconds.
**Output:** `results/classification.csv`.
**Limitation:** These two models use different feature encoding and defaults; their accuracies do **not** replicate the paper's hyperparameter-tuned results or isolate framework speed perfectly. Treat as an additional exploratory comparison.

### `src/plots.py`
**Purpose:** Converts collected measurements into figures you can cite in a paper.
**How it works:** Reads `results/benchmark.csv`, groups by framework/mode/number of records, calculates mean processing time, total time, throughput, and storage overhead, then saves three PNG figures and a summary CSV.
**Outputs:** `results/graphs/summary.csv`, `total_time.png`, `throughput.png`, `storage_overhead.png`.
**Important:** If you haven't run benchmarks yet, it refuses to invent graphs.

### `tests/test_core.py`
**Purpose:** Tests encryption correctness and the reducer logic without downloading the huge dataset.
**How it works:** Uses two synthetic *test fixtures* only. Tests the label rule, AES round trip, RSA-wrapped key recovery, tamper rejection, file-level round trip, and identical statistics for Spark-style and Hadoop-style logic.
**Output:** Pass/fail report from `python -m pytest -q`. These tests do not guarantee Spark or Hadoop jobs will work on a specific PC.

### `docs/METHODOLOGY_NOTES.md`
**Purpose:** Lists precisely what the implementation measures and how to word the paper without overstating results.

### `docs/SUBMISSION_CHECKLIST.md`
**Purpose:** A quick final checklist of commands and GitHub files to commit.

### `data/` and `results/`
`data/raw/` holds the source NVIDIA Parquet; `data/prepared/` holds JSONL subsets; `data/encrypted/` holds encrypted copies. These are too large for regular Git. `results/benchmark.csv` is the measured numeric record. `results/graphs/` contains figures produced from that CSV; **commit the CSV and PNGs after verifying them**.

## 4. What gets timed and what doesn't

| Quantity | Measured where | Includes | Excludes |
|---|---|---|---|
| `encryption_s` | `crypto.encrypt_file` | AES encryption + writing encrypted lines | download, JSONL preparation |
| `key_wrap_s` | `benchmark.py` | RSA key generation, wrapping/unwrapping | Spark/Hadoop processing |
| `processing_s` | `spark_job.run_spark` or Hadoop subprocess | file read, optional decryption, category statistics | encryption setup |
| `total_s` | controller sum | encryption + key handling + processing | download and dataset preparation |
| storage overhead | `plots.py` | size difference: Base64 encrypted JSONL vs plaintext JSONL | original Parquet compression ratio |

Each method uses the same prepared file. If ciphertext is damaged, the tag check rejects it. A successful trial has matching category totals across all methods.

## 5. Easy explanation for a presentation

> We use NVIDIA's synthetic private-document dataset. First, we read the official Parquet corpus and make reproducible size subsets. Then we benchmark three conditions: original data, AES-GCM encryption, and AES-GCM with RSA key wrapping. For each condition, Spark and Hadoop read the same document text and count documents, characters, and words by category. The encrypted conditions decrypt records before counting. We verify that the totals match and measure the additional runtime and storage space caused by encryption. Finally, the results scripts draw performance and scalability charts.

## 6. Common problems

- `ModuleNotFoundError`: activate `.venv`, install `requirements.txt`, and run commands from repository root.
- `java not found`: install Java 17; Spark 4.0.4 supports it.
- `corpus.parquet` missing: `prepare_data` downloads the official file automatically; check disk and network.
- Out of disk space: the decoded JSONL and encrypted copies can exceed the ~6.43 GB Parquet input. Run small tests and delete unwanted encrypted intermediates.
- Hadoop Streaming JAR not found: use Spark-only mode first; install Hadoop separately for comparison.
- Graph file missing: run the benchmark first; charts are generated only from actual rows in `results/benchmark.csv`.


## 7. Team-contributed research notebooks (primary paper experiments)

The following **original, unchanged** notebooks are now in `notebooks/`:

- `Main experiments.ipynb` — actual text encryption, ML comparisons, and large Parquet scale-up.
- `Follow-up Experiments.ipynb` — identical train/test splits, baselines, and independent training comparisons; see hard-coded prior results caveat.
- `Hadoop vs Spark.ipynb` — Hadoop Streaming versus Spark one-pass and iterative experiments.

For a step-by-step explanation of **each notebook**, its cells, outputs, requirements, and relationship to the standalone scripts, read [TEAM_NOTEBOOK_GUIDE.md](TEAM_NOTEBOOK_GUIDE.md). These notebooks produce *different* benchmarks from `src/benchmark.py`, so do not merge their results without checking the measurement definitions.
