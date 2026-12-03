# Methodology notes for the final report

## Dataset
- **NVIDIA Privasis-USA, `corpus` configuration**: official Parquet file `corpus.parquet`.
- Source fields: `id`, `record_tags`, `record`. For benchmarking, map to `id`, first tag as `category`, and `text`.
- The main corpus has approximately one million records; `0` in preparation/benchmark commands means the entire file, not 0 rows.
- We do **not** train on the additional sanitization split by default.

## Planned experiment
- Same first N documents at each size for both processing engines.
- Three modes: unencrypted, AES-256-GCM, AES-256-GCM + RSA-2048 OAEP key wrapping.
- Identical one-pass workload: documents, characters, whitespace-separated words grouped by first tag.
- Record encrypted storage bytes, AES write time, key-wrap overhead, engine read+processing time, total end-to-end time, throughput, and correctness checks.
- Each run repeats under the same hardware; report mean, variation and number of repetitions.

## Crucial distinctions from the uploaded 9-page report
- The report's **early methodology** still mentions generated financial transactions; update it to Privasis-USA.
- The report's **final results** additionally include ML classifier accuracy/training, Parquet encryption storage, sequential vs. distributed gradient descent, etc. Those are **not all reproduced** by this one-pass encryption benchmark. The included optional `classify.py` provides a simpler ML exploratory comparison only.
- The code measures decryption during the processing job; it does not separately measure `decryption_s` in this implementation.
- Hadoop's local mode does **not** test HDFS or a multi-node cluster.
- Because encrypted data is stored as Base64 JSONL, storage overhead cannot be compared directly with encryption of compressed Parquet data as quoted in the report.
- Hadoop process startup and Spark context startup are not treated identically; describe any framework comparison as local end-to-end job time.

## Reproducibility information to report
- PC processor model, physical/WSL RAM, OS, Python, Java, Spark, Hadoop and package versions.
- Source `corpus.parquet` revision/date, file size, sample sizes, number of trials, thread count.
- Actual per-run CSV, means/variation, and category-totals validation.
- Do not claim the original paper's values were replicated if they were not measured again.

## Related literature
- Main survey: https://www.sciencedirect.com/science/article/pii/S2590123025022753
- Dataset: https://huggingface.co/datasets/nvidia/Privasis-USA

## Added primary team notebook experiments
- The notebook workflows include **classification accuracy and training time**, Parquet-based record-level AES-GCM storage overhead, full-corpus Spark scaling, and Hadoop Streaming versus Spark comparisons (including gradient descent). These are broader than the simplified JSONL CLI experiment described above.
- `Main experiments.ipynb` uses the source corpus and five single-tag classes for the small ML task, then first-tag labels and >=100-record classes in the large 16-class task.
- `Follow-up Experiments.ipynb` creates fixed 80/20 splits, computes majority-class baselines, and contains earlier Spark rows when `RERUN_SPARK_16=False`; those rows are **not freshly measured**.
- `Hadoop vs Spark.ipynb` measures local-mode Hadoop Streaming alongside Spark and uses equivalent input text files; it does not demonstrate a real distributed Hadoop cluster.
- Cite measured CSV/figures from the matching notebook. Report which notebook and run generated each table, especially when samples/splits differ.
