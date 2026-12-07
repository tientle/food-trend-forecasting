# Methodology

## Research question and data

Can historical search behavior identify foods likely to experience sustained growth in search interest, and how does the model's outlook compare with Whole Foods Market's 2027 predictions?

The dataset contains 71 US search terms (51 Whole Foods candidates and 20 comparison terms), each with 260 weekly observations from December 5, 2021 through November 22, 2026. Google Trends series are independently normalized to 0–100. Raw files, collection manifests and quality summaries are retained in `data/`. Low-volume and review-needed series are flagged rather than automatically discarded; forecast eligibility is evaluated using recent history.

## Exploratory analysis

`notebooks/02_exploratory_analysis.ipynb` examines recent growth, longer-term momentum, seasonality and sustained growth. These analyses motivate the use of multiple time windows rather than relying on recent spikes alone. Figures and summary tables are retained in `outputs/`.

## Prediction target

For each term and week t, calculate the mean interest over the trailing 12 weeks (including t) and the mean over the next 12 weeks (excluding t). The target is 1 when future mean / trailing mean − 1 is at least 0.25, and 0 otherwise. Observations without a complete future window or valid features are excluded from supervised evaluation. The future window is used only to construct labels, not as a model input.

## Features

The notebook and `src/features.py` calculate the same 11 features using only observations through the current event date. Let M(k) denote the trailing k-week mean.

| Feature | Definition |
|---|---|
| growth_4w | M(4) / preceding non-overlapping 4-week mean − 1 |
| growth_12w | M(12) / preceding non-overlapping 12-week mean − 1 |
| growth_yoy | M(4) / corresponding 4-week mean one year earlier − 1 |
| momentum_4_12 | M(4) / M(12) |
| momentum_12_26 | M(12) / M(26) |
| momentum_12_52 | M(12) / M(52) |
| relative_volatility_12w | Trailing 12-week sample standard deviation / M(12) |
| nonzero_ratio_12w | Fraction of the last 12 weeks with positive interest |
| current_relative_interest | Current weekly interest / M(12) |
| week_sin | sin(2π × ISO week / 52.1775) |
| week_cos | cos(2π × ISO week / 52.1775) |

Eligibility requires at least 56 historical observations, eight nonzero weeks in the trailing 12 weeks, positive trailing mean and finite features. Division by zero produces missing features and prevents inference.

## Model development and evaluation

The chronological split avoids training on labels whose outcome windows extend into the validation period, and applies the same restriction between validation and test.

| Split | Observations | Event dates |
|---|---:|---|
| Training | 5,869 | Dec 25, 2022–Oct 6, 2024 |
| Validation | 2,624 | Jan 5–Oct 5, 2025 |
| Test | 2,312 | Jan 4–Aug 30, 2026 |

Logistic regression and random forest variants were compared against simple baselines. Average precision was used for model selection because positive outcomes are relatively uncommon. The selected random forest has 300 trees, maximum depth 8, minimum leaf size 20, square-root feature sampling and random seed 42. Its validation average precision was 0.390. The alert threshold of 0.26 maximized validation F1; the held-out test was used for evaluation rather than threshold tuning.

Test results: accuracy 0.815, precision 0.389, recall 0.479, F1 0.429, ROC AUC 0.785, average precision 0.365 and Brier score 0.108. The majority baseline has higher accuracy (0.855) but detects no positive outcomes. The model improves average precision over the momentum baseline (0.210) and majority baseline (0.145). Longer-term momentum, current relative interest and year-over-year growth were the strongest permutation-importance signals; these associations are not causal.

## Streaming implementation

The producer sorts historical observations by timestamp and search term, constructs deterministic SHA-256 event IDs and publishes JSON to `food-search-observations`. The region/term key maintains ordering for each series across three Kafka partitions. Separate storage and analytics consumer groups receive the same stream.

The storage consumer inserts raw events into PostgreSQL. The analytics consumer persists its own history, retrieves up to 56 observations at or before each incoming event timestamp, calculates features and applies the saved random forest to eligible events starting January 2026. The output includes the 12-week forecast end date, probability, alert flag and feature vector. Unique constraints and post-transaction offset commits support idempotent reprocessing. The single-broker setup is for local demonstration, not production fault tolerance.

The local dashboard reads raw observations and predictions from PostgreSQL every five seconds. The public app uses exported results, with an independent playback cursor per browser session and event-ID matching to avoid displaying forecasts before their associated observations. Public playback does not execute Kafka, PostgreSQL writes or new inference.

The recorded complete run produced 18,460 raw observations and 3,095 predictions. Four feature tests cover insufficient history, zero interest and parity with the notebook's latest feature vectors and predictions.

## Early 2027 outlook

The final observation date is November 22, 2026, and the 12-week forecast ends February 14, 2027. Of 71 terms, 64 were eligible and 36 triggered alerts. The highest estimated probabilities were single origin coffee (69.4%), cascara (57.9%) and panna cotta (45.1%). Of 22 selected Whole Foods 2027 proxy terms, 14 received alerts, five did not and three were ineligible. The 14/19 overlap among eligible terms is descriptive agreement, not a measure of forecast accuracy.

## Limitations and future work

- Search interest is an attention proxy, not direct evidence of purchases, demand or consumption. Search intent may reflect concern rather than adoption.
- Independently normalized series do not measure comparable absolute search volume. Collection-window normalization and candidate selection can introduce retrospective information; this is not a fully prospective backtest.
- The selected terms are not representative of all foods. Whole Foods categories are represented by selected search-term proxies.
- The annual Whole Foods outlook and the model's 12-week target are different objectives. The final forecast requires future observations for evaluation.
- Model probabilities have not been independently calibrated; the 26% alert threshold is a classification decision rule, not a guarantee of growth.
- Historical replay simulates event arrival rather than collecting live Google searches. Public playback is a recorded demonstration, not a hosted end-to-end Kafka system.
- Future work could use point-in-time data collection, broader candidate sampling, calibrated probabilities, additional rolling-origin evaluations and a hosted streaming backend.

## Reproducibility

Run notebooks in numerical order for collection, EDA and modeling using the retained raw data. The saved model, metadata, specification and evaluation outputs allow inference without retraining. Follow the root README for Docker startup, streaming, dashboard access and tests.
