# Delivery Lab

A small PySpark project for SICT 4313. Users can upload order data, clean it, run four analyses and download a ZIP of the results.

## Cloud demo

Open [Delivery Lab](https://symmetrical-umbrella-5gpgpxwv5x5phvp4q-8000.app.github.dev/) while the owner's codespace is running. Use synthetic data only. Choose **Open cloud test** to inspect the first completed job or **Storage check** to see the verified files. For a new job, download the sample, select it under New analysis, leave all boxes checked and submit. The cloud limit is 48 MB per request. History is scoped to the browser session except for the shared sample.

The service uses two one-core Spark Standalone workers on one GitHub Codespaces VM. It reads and writes files under /workspaces/.delivery-store/jobs. Data stays on the codespace volume until the codespace is deleted. It is separate from the Git repository. The full performance tests below used another single host with more worker processes.

The demo can stop after inactivity. The owner can resume the existing codespace at https://github.com/codespaces and check the visibility of port 8000 in Ports. If the service has not started, run the command below once from the repository root and check /tmp/delivery-start.log. Share only the application on port 8000. Keep the editor and Spark administration ports private.

```bash
setsid -f python3 -u cloud.py > /tmp/delivery-start.log 2>&1 < /dev/null
```

If the shared demo is asleep, a reviewer with repository access can open Code, Codespaces, Create codespace on main using their own allowance. Wait for setup and open port 8000 from the Ports tab. This creates an independent copy of the app and a separate test job. Check your included quota first. The project also runs on Linux using the steps below.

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
