from __future__ import annotations

import json
import urllib.request
import zipfile
from io import BytesIO, StringIO

import pandas as pd
from openpyxl.formatting.rule import ColorScaleRule
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

from app.schemas import Product


ESSENTIAL_COLUMNS = [
    "Rank",
    "ASIN",
    "Product Name",
    "Brand Name",
    "Rating",
    "Number of Reviews",
    "Overall Bought Count",
    "Product Price",
    "Current Total Revenue",
]


def product_url(product: Product) -> str:
    if product.product_url:
        return product.product_url
    if product.parent_asin:
        return f"https://www.amazon.in/dp/{product.parent_asin}"
    return ""


def product_row(product: Product) -> dict[str, object]:
    return {
        "Rank": product.rank_number or product.product_rank,
        "ASIN": product.parent_asin,
        "Product Name": product.name,
        "Brand Name": product.brand_name,
        "Rating": product.rating,
        "Number of Reviews": product.reviews,
        "Overall Bought Count": product.visible_bought_count,
        "Product Price": product.price,
        "Current Total Revenue": product.parent_product_revenue or product.revenue,
    }


def products_frame(products: list[Product]) -> pd.DataFrame:
    rows = [product_row(product) for product in products]
    return pd.DataFrame(rows, columns=ESSENTIAL_COLUMNS)


def export_csv(products: list[Product]) -> bytes:
    return products_frame(products).to_csv(index=False).encode("utf-8-sig")


def export_json(products: list[Product]) -> bytes:
    payload = {"products": [product_row(product) for product in products]}
    return json.dumps(payload, indent=2, ensure_ascii=False).encode("utf-8")


def export_txt(products: list[Product]) -> bytes:
    buffer = StringIO()
    for product in products:
        buffer.write(
            f"{product.rank_number or product.product_rank} | {product.parent_asin} | "
            f"{product.name} | {product.brand_name} | {product.rating} | {product.reviews} | "
            f"{product.visible_bought_count} | {product.price:.2f} | "
            f"{(product.parent_product_revenue or product.revenue):.2f}\n"
        )
    return buffer.getvalue().encode("utf-8")


def write_frame(writer: pd.ExcelWriter, frame: pd.DataFrame, sheet_name: str) -> None:
    safe = frame.copy()
    if safe.empty:
        safe = pd.DataFrame({"Message": ["No rows available for this sheet"]})
    safe.to_excel(writer, index=False, sheet_name=sheet_name[:31])


def export_excel(products: list[Product]) -> bytes:
    parents = products_frame(products)
    output = BytesIO()
    with pd.ExcelWriter(output, engine="openpyxl") as writer:
        write_frame(writer, parents, "Products")
        workbook = writer.book
        for worksheet in workbook.worksheets:
            worksheet.freeze_panes = "A2"
            worksheet.auto_filter.ref = worksheet.dimensions
            for cell in worksheet[1]:
                cell.font = Font(bold=True, color="FFFFFF")
                cell.fill = PatternFill(start_color="1F4E78", end_color="1F4E78", fill_type="solid")
                cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
            headers = [str(cell.value or "") for cell in worksheet[1]]
            if "ASIN" in headers:
                asin_column = headers.index("ASIN") + 1
                for row_index, product in enumerate(products, start=2):
                    cell = worksheet.cell(row=row_index, column=asin_column)
                    link = product_url(product)
                    if link:
                        cell.hyperlink = link
                        cell.font = Font(color="0563C1", underline="single")
            for column_index, column_cells in enumerate(worksheet.columns, start=1):
                width = min(max(len(str(cell.value or "")) for cell in column_cells) + 3, 60)
                worksheet.column_dimensions[get_column_letter(column_index)].width = max(width, 12)
                header = headers[column_index - 1]
                if header in {
                    "Product Price",
                    "Current Total Revenue",
                }:
                    for cell in column_cells[1:]:
                        cell.number_format = '"INR" #,##0.00'
                elif header in {"Rating"}:
                    for cell in column_cells[1:]:
                        cell.number_format = '0.00'
            for metric in ["Current Total Revenue"]:
                if metric in headers and worksheet.max_row > 2:
                    col = get_column_letter(headers.index(metric) + 1)
                    worksheet.conditional_formatting.add(
                        f"{col}2:{col}{worksheet.max_row}",
                        ColorScaleRule(
                            start_type="min",
                            start_color="FCA5A5",
                            mid_type="percentile",
                            mid_value=50,
                            mid_color="FDE68A",
                            end_type="max",
                            end_color="86EFAC",
                        ),
                    )
    output.seek(0)
    return output.read()


def export_images(products: list[Product]) -> bytes:
    output = BytesIO()
    image_urls = [product.image_url for product in products if product.image_url]
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("image_urls.txt", "\n".join(image_urls) or "No image URLs were captured for this export.")
        for index, product in enumerate([item for item in products if item.image_url][:50], start=1):
            try:
                with urllib.request.urlopen(product.image_url, timeout=8) as response:
                    content_type = response.headers.get("content-type", "")
                    extension = ".jpg"
                    if "png" in content_type:
                        extension = ".png"
                    elif "webp" in content_type:
                        extension = ".webp"
                    archive.writestr(f"images/{index:03d}-{product.id}{extension}", response.read())
            except Exception:
                continue
    output.seek(0)
    return output.read()
