# Team research notebooks — start here

**The three notebooks contributed by Tioluwani Onadeji are now included unchanged in `notebooks/`.** They are the primary reference for the wider experiments and results in the uploaded team report. The standalone `src/` scripts remain as a **separate, simpler and independently tested one-pass benchmark**, not a replacement or exact reproduction of the notebooks.

| Research notebook | Role | Important outputs |
|---|---|---|
| [`Main experiments.ipynb`](notebooks/Main%20experiments.ipynb) | Original AES-GCM/hybrid encryption, scikit-learn versus Spark classification, Spark MLlib alternatives, and large-corpus scale-up | `results/model_results.csv`, `results/bigdata_results.csv`, tables, figures |
| [`Follow-up Experiments.ipynb`](notebooks/Follow-up%20Experiments.ipynb) | Fixed splits, majority baselines, comparable classification, scale-up, NumPy/Spark gradient descent | `results_fixes/*.csv`, `results_fixes/*.tex`, charts |
| [`Hadoop vs Spark.ipynb`](notebooks/Hadoop%20vs%20Spark.ipynb) | Hadoop 3.4.1 local Streaming comparisons: plaintext/AES/hybrid one-pass jobs and iterative gradient descent | `results_hadoop/*.csv`, tables, charts |

**Suggested notebook order:** Main experiments → Follow-up Experiments → Hadoop vs Spark. On a new PC, open in **VS Code Jupyter on WSL2** or the cloud notebook environment originally used. Activate your Python environment, install `requirements.txt`, and choose the matching kernel. The original notebook cells contain `!pip install` commands intended for cloud notebooks and use Linux paths including `/tmp/big`, `/tmp/hd`, and `/opt/hadoop-3.4.1`; check the paths, disk space, memory and permissions before executing. The Hadoop notebook attempts a Hadoop download and system package installation; **do not run that cell blindly** on your PC. See [notebook guide](docs/TEAM_NOTEBOOK_GUIDE.md).

Notebook outputs already embedded in uploaded files are **previously recorded results**, not fresh verification on this PC. The follow-up notebook also has a **hard-coded table of earlier Spark results** when `RERUN_SPARK_16=False`. Re-run the cells or clearly label reused results before claiming new benchmark measurements. The notebooks and CLI scripts use different preprocessing, storage formats, and timing boundaries, so **do not combine their CSV files into a single direct performance comparison**.

---

# Encrypting Big Data: Spark vs. Hadoop MapReduce

**Course topic:** Cybersecurity and Privacy  
**Dataset:** [NVIDIA Privasis-USA](https://huggingface.co/datasets/nvidia/Privasis-USA) (official main corpus, not generated transaction records).  
**Team:** Aryaunna Armstrong (lead), Tioluwani Onadeji.  
**Final presentation:** December 4, 2026.

This repository implements a repeatable experiment comparing **plaintext**, **AES-256-GCM**, and **hybrid AES-GCM + RSA-OAEP** while aggregating document counts, characters, and words by the first Privasis record tag. Spark is the primary engine; Hadoop Streaming can run equivalent jobs using a locally installed Hadoop distribution. Classification is an **optional independent analysis**.

## Start here (Windows PC: WSL2 Ubuntu)

Open Ubuntu/WSL2 and clone the project **inside Linux home** (`~/...`) for improved filesystem performance.

```bash
sudo apt update
sudo apt install -y openjdk-17-jdk python3-venv python3-pip
java -version
python3 --version
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pytest -q
```

Download and prepare corpus subsets. **This downloads the official `corpus.parquet` (~6.43 GB)**; ensure you have enough disk space for processed and encrypted copies (plan for tens of GB).

```bash
python -m src.prepare_data --sizes 10000 100000 500000 0
```

`0` means **the full corpus** (the report describes ~999,913 records). Preparation writes JSONL with the same fields for both frameworks. Expect temporary storage usage many times greater than the download size.

Run a *small pilot* first; do not include pilot results in final measurement CSV:

```bash
python -m src.benchmark --sizes 10000 --repeats 1 --threads 4
```

Run the actual Spark experiment. Clear the pilot CSV before the final run:

```bash
rm -f results/benchmark.csv
python -m src.benchmark --sizes 100000 500000 0 --repeats 3 --threads 4
python -m src.plots
```

**Hadoop comparison:** Install Hadoop 3.x, locate `hadoop-streaming-*.jar`, and confirm `hadoop version` works. Run, for example:

```bash
python -m src.benchmark --sizes 10000 --repeats 1 --threads 4 --framework both \
  --streaming-jar /path/to/hadoop-streaming-VERSION.jar
```

**Optional classifier:**

```bash
python -m src.classify --input data/prepared/privasis_10000.jsonl --rows 10000 --engine both
```

## Output files

- `results/benchmark.csv`: measured per-run encryption, processing, and storage metrics.
- `results/graphs/summary.csv`: mean by engine, mode, and record count.
- `results/graphs/*.png`: generated plots for the paper.
- `results/classification.csv`: optional document-classification accuracy and training time.

## Do not overclaim

- The code does **not** reproduce values in the uploaded report automatically. It must be executed and benchmarked on your actual system.
- Spark `local[4]` and Hadoop local mode are **single-machine**, not a distributed cluster comparison.
- Keys are provided to subprocesses/executors for a classroom experiment: this is **not production key management**.
- The AES storage comparison includes Base64 and JSONL overhead; it is **not identical** to column-level Parquet encryption.
- Spark/Hadoop times may include different startup/IO costs. Report hardware, versions, repeated trials, and this limitation.
- The optional classifiers use different feature encodings; their accuracy results aren't a controlled algorithm-only comparison.

**Read [docs/FILE_GUIDE.md](docs/FILE_GUIDE.md) for every file and how the pipeline works.**
