# Sales Geographic Heatmap

Interactive, order-level geographic sales heat map across Indian pincodes sourced directly from BigQuery (`salesdata-498810.sales_db.vw_sales_complete`).

## Features
- **Order-Level Deduplication:** Aggregates by `(voucher_type, voucher_no)` with forward-fill for multi-line invoices so every unique order counts once while summing full Revenue, Qty, and Gross Margin.
- **Financial Year Subdivision:** Dynamically groups months into Indian Financial Years (`FY26: Apr-25 – Mar-26`, `FY27: Apr-26 – MTD`, and future FYs automatically as data lands).
- **Translucent Light-Mode Cartography:** Always-light Google Road / Esri Light / Satellite basemaps with translucent heatmap glow and **% contribution-sized circles** (`radius ∝ √share`).
- **Interactive Exploration:** Multi-dimensional filters (Segment, Channel, Vehicle Type, Product, Fulfillment Hub), city quick-jumps, pincode search, monthly timelapse, viewport-filtered Top Pincodes leaderboard, Voucher-level Pincode Inspector, and CSV export.

## Syncing Latest Data from BigQuery

### Option 1: Local One-Command Sync
Requires `bq` CLI authenticated to `salesdata-498810` (or `google-cloud-bigquery` with ADC):
```bash
python sync_from_bq.py
git add index.html && git commit -m "Sync latest BigQuery sales data" && git push
```

### Option 2: Automated Daily GitHub Actions Sync
1. Create a GCP Service Account on `salesdata-498810` with roles **BigQuery Data Viewer** and **BigQuery Job User** and download its JSON key.
2. In this GitHub repository, go to **Settings → Secrets and variables → Actions → New repository secret**.
3. Name it `GCP_SA_KEY` and paste the JSON key contents.
4. The workflow `.github/workflows/sync-bigquery.yml` will automatically refresh `index.html` every morning at **07:00 IST** (or trigger manually anytime under the **Actions** tab).

## Security Reminder
- Restrict your Google Maps API key in Google Cloud Console under **HTTP referrers** to `https://trushtnm.github.io/*` (and `http://localhost/*` if testing locally).
