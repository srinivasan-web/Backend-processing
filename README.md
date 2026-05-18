# Backend-processing

Backend-only Amazon product-level scraping engine.

## Run

```txt
python -m pip install -r requirements.txt
python -m playwright install chromium
python main.py
```

Direct run:

```txt
python main.py --url "https://www.amazon.in/gp/bestsellers/sports/ref=zg_bs_nav_sports_0" --count 100
```

The scraper exports rank-wise product data to:

```txt
output/amazon_products.xlsx
```

## Scope

- Exports products rank-wise in ascending order.
- Scrapes product detail pages concurrently for better throughput.
- Scrapes up to 100 bestseller products.
- Extracts only live product-level data.
- Does not scrape or click product variants.
- Calculates `Total Revenue = Product Price * Overall Bought Count`.
- Exports columns in this order: `Rank`, `ASIN`, `Product Name`, `Brand Name`, `Rating`, `Number of Reviews`, `Overall Bought Count`, `Product Price`, `Current Total Revenue`.
- In Excel exports, each `ASIN` value is a clickable link to the live Amazon product URL.
