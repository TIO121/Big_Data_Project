# Submission checklist

- [ ] `python -m pytest -q` passes.
- [ ] `python -m src.prepare_data --sizes 10000 100000 500000 0` completes (official source).
- [ ] `python -m src.benchmark --sizes 10000 --repeats 1 --threads 4` completes.
- [ ] Remove pilot `results/benchmark.csv` before actual runs.
- [ ] Run 3 repeats at 100K, 500K, and full corpus with Spark.
- [ ] If Hadoop installed, run `--framework both --streaming-jar PATH` for a matched comparison.
- [ ] Run `python -m src.plots`, confirm actual PNGs and summary CSV.
- [ ] Verify report claims against measured results rather than transferring numbers from other runs.
- [ ] Record hardware and installed package versions in the final methodology.
- [ ] Commit code, documentation and small output CSV/PNGs; **never commit raw or encrypted datasets or keys**.

## Git commands (from project root)

```bash
git status
git add README.md requirements.txt .gitignore src/ hadoop/ tests/ docs/
git add -f results/benchmark.csv results/graphs/summary.csv results/graphs/*.png
git commit -m "Add Privasis-USA Spark Hadoop privacy experiment and measured results"
git push -u origin HEAD
```

If benchmark results do not exist yet, omit the `git add -f` line and commit the code first. Do not commit made-up results.

## Added: teammate notebook submission
- [ ] All three notebooks appear under `notebooks/` and open in VS Code.
- [ ] Read `docs/TEAM_NOTEBOOK_GUIDE.md` for inputs, outputs and Linux-only setup.
- [ ] Confirm which notebook results are actually **rerun** on this PC and which are saved from earlier runs.
- [ ] Correct the paper's outdated transaction-data methodology to match Privasis-USA text documents and the performed tasks.
- [ ] Label reused `PREV_SPARK_16` results; do not present them as matched-split reruns.
- [ ] For the full paper's ML and Hadoop results, collect their original `results/`, `results_fixes/`, `results_hadoop/` CSVs and figures where possible.

Git upload of the new notebooks and guides:

```bash
git add notebooks/ docs/ README.md requirements.txt tests/
git commit -m "Integrate teammate Privasis research notebooks and documentation"
git push -u origin HEAD
```
