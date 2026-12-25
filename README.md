# Delivery Lab

A small PySpark project for SICT 4313. Users can upload order data, clean it, run four analyses and download a ZIP of the results.

## Run the project

The source files are collected in **setup_project.py**. Each section contains one file as plain text. The script writes a new folder without changing an existing installation. Use Python 3.12 with Java 17 or 21 on Linux.

```bash
python setup_project.py
cd delivery-lab
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python generate.py --rows 10000 --out demo.parquet
python verify.py
bash start.sh
```

Open http://127.0.0.1:8000 and submit demo.parquet. The first run starts the Spark driver. Use the generated README for the desktop client and optional AWS setup. The generated sample data, output JSON files and performance measurements use no personal data.

## What we measured

Run `python generate.py` for the full dataset. We used 3,001,000 synthetic orders and kept 2,994,000 after cleaning. The tasks include linear regression, K-Means, zone summaries and monthly summaries. The mean absolute prediction error was 2.39 minutes.

| Active workers | Zone mean (s) | Month mean (s) |
|---|---|---|
| 1 | 3.6944 | 1.6645 |
| 2 | 2.9683 | 1.6456 |
| 4 | 1.6348 | 1.0707 |
| 8 | 2.6480 | 1.5373 |

These are means of three trials on one host with separate Spark workers. The evidence folder includes the raw times. Use `python -m pip install matplotlib` and then `python plot.py` to draw the chart. The EC2 and S3 configuration has not been tested on AWS.
