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
python main.py --url "https://www.amazon.in/gp/bestsellers/sports/ref=zg_bs_nav_sports_0" --count 20
```

The scraper exports rank-wise product data to:

```txt
output/amazon_products.xlsx
```

## Scope

- Scrapes products rank-wise in ascending order.
- Extracts only live product-level data.
- Does not scrape or click product variants.
- Calculates `Total Revenue = Product Price * Overall Bought Count`.
