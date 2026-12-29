# Tracker-X

A scheduled GitHub Action that writes live index, commodity and crypto prices to a private Google Sheet every hour.

[![Sync](https://github.com/HarshSalunkhe2005/Tracker-X/actions/workflows/sync_sheet.yml/badge.svg)](https://github.com/HarshSalunkhe2005/Tracker-X/actions/workflows/sync_sheet.yml)
[![CI](https://github.com/HarshSalunkhe2005/Tracker-X/actions/workflows/ci.yml/badge.svg)](https://github.com/HarshSalunkhe2005/Tracker-X/actions/workflows/ci.yml)

## What it tracks

NASDAQ, S&P 500, Dow Jones, Sensex, Nifty 50, Nikkei 225, gold, silver, Brent oil, Bitcoin and Ethereum.

Everything comes from Yahoo Finance. If Yahoo fails for Bitcoin or Ethereum, CoinGecko fills in, without the 5-year range. Indices are in their own currency. Gold and silver are US futures in dollars per troy ounce.

## Sheet layout

| Cells | Content |
|---|---|
| `A2:F12` | Asset, price, 52-week low, 52-week high, 5-year low, 5-year high |
| `A14` | Last update, India time |
| `A15` | Last update, Uganda time |

Row 1 is yours for headings. No other cell is touched.

## When something fails

- Each request has a timeout and up to three retries.
- Missing, zero or non-numeric prices are rejected.
- A failed asset keeps its last good row. The other rows still update, in one write.
- If half the assets or more fail, the run goes red.
- Every run prints its numbers in the Actions summary.

GitHub switches off schedules in public repos after 60 days without activity, so each run also re-enables its own workflow.

## Set up your own

1. In Google Cloud, enable the **Google Sheets API**, create a **service account** and download its JSON key.
2. Share your sheet with the service account's email as an **Editor**.
3. In the repo, open **Settings > Secrets and variables > Actions** and add two secrets:
   - `GCP_SA_KEY`: the whole JSON key
   - `SPREADSHEET_ID`: the long ID in the sheet's URL
4. Open **Actions > Sync Google Sheet > Run workflow**.

To change what is tracked, edit `ASSETS` in `main.py`. The clocks sit in rows 14 and 15, so move them if you go past 11 assets.

## Run it locally

```bash
python -m venv .venv
.venv\Scripts\activate            # macOS/Linux: source .venv/bin/activate
pip install --require-hashes -r requirements-dev.txt
python main.py --dry-run          # fetches and prints, never opens the sheet
pytest
```

Dependencies are pinned with hashes. Edit the `.in` files, then run
`uv pip compile --universal --generate-hashes requirements.in -o requirements.txt` (same for `-dev`).
