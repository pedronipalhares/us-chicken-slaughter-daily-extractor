# US · Chicken slaughter daily

Track daily chicken processing pace and compare cumulative activity over equivalent operating weeks.

**Poultry and eggs** · Python 3.11 · [Portfolio index](https://github.com/pedronipalhares/br-slaughter-ibge-extractor/tree/portfolio)

> **Download verified** · The live run produced 1 local file(s) and passed the runner’s output checks. This confirms retrieval at test time. It does not establish that every historical period is complete.

## Data and method

**Source** — `marsapi.ams.usda.gov`

1. [us_chicken_slaughter_daily](extractors/us_chicken_slaughter_daily.py) → `US_CHICKEN_SLAUGHTER_DAILY.csv`.

**Implementation guide** — [`fetch_chicken_slaughter_data()`](extractors/us_chicken_slaughter_daily.py#L84) · [`process_chicken_slaughter_data()`](extractors/us_chicken_slaughter_daily.py#L146)

## Installation

Use an isolated environment. The commands below use macOS or Linux.

```sh
git clone https://github.com/pedronipalhares/us-chicken-slaughter-daily-extractor.git
cd us-chicken-slaughter-daily-extractor
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

## Access and configuration

Use your own authorized account or API key. You can export environment variables directly or create a local file with blank fields.

```sh
cp -n .env.example .env
chmod 600 .env
```

Open `.env` in a text editor. Existing environment variables take precedence. Never share the file, request headers or unredacted tracebacks.

- `AMS_API_KEY` — USDA Agricultural Marketing Service report access.

## Run and verify

```sh
python -m unittest -v
python run.py --check
python run.py
```

The tests load the source modules with outbound connections disabled and check local file writes, empty results, path containment and log redaction. The second command prints the [execution plan](source.json) without downloading data. The final command runs the pipeline.

## Outputs

Look under `datasets/`. The runner checks for populated files and reports how many were written during this run. A prior file can remain available when the source has no update. Check observation dates before using it.

| File or pattern | Fields and units |
| --- | --- |
| `US_CHICKEN_SLAUGHTER_DAILY.csv` | `report_date`, `published_date`, `slaughter_date`, `commodity`, `period`, `revision`, `slaughter_head`, `week_ago_head`, `year_ago_head`, `week_to_date_head`, `prev_week_to_date_head`, `last_year_week_to_date_head`, `current_year_to_date_head`, `previous_year_to_date_head` and 1 more |

## Inspect a result

Run this from the repository root after a successful refresh.

```python
from pathlib import Path

import pandas as pd

files = sorted(Path("datasets").glob("US_CHICKEN_SLAUGHTER_DAILY.csv"))
if not files:
    raise FileNotFoundError("Check the download summary and available products.")
frame = pd.read_csv(files[0], low_memory=False)
print(files[0].name, frame.shape)
print(frame.columns.tolist())
print(frame.tail(5).to_string(index=False))
```

## Troubleshooting and reproducibility

- **Access error** — Check the provider’s availability and your access rights. For HTTP 429, wait before retrying. Keep certificate verification enabled.
- **Empty or changed output** — Compare the source release with the expected fields above. Review the parser before filling gaps or treating missing values as zero.
- **Revision history** — Archive dated copies outside Git and record the retrieval date and source release. Re-running the same query can revise prior periods.

The repository tracks code and declared reference files. Credentials, local inputs, downloaded data, logs and virtual environments stay out of Git. Review the original provider’s terms before sharing derived data.
