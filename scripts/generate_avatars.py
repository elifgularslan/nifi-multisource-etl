#!/usr/bin/env python3
"""
Generate clean, modern employee portrait JPGs for all 14 employees in data/emp.csv
and also export data/expenses.json from data/expenses.csv for mongoimport.
"""
import csv
import json
from pathlib import Path
from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
IMG_DIR = DATA_DIR / "images"
IMG_DIR.mkdir(parents=True, exist_ok=True)

DEPT_PALETTES = {
    "10": ("#1e3a8a", "#3b82f6", "#dbeafe"),  # Accounting - Blue
    "20": ("#4c1d95", "#8b5cf6", "#ede9fe"),  # Research - Violet
    "30": ("#064e3b", "#10b981", "#d1fae5"),  # Sales - Emerald
    "40": ("#78350f", "#f59e0b", "#fef3c7"),  # Operations - Amber
}


def create_avatar(name: str, job: str, deptno: str, out_path: Path):
    w, h = 256, 256
    bg_dark, accent, light = DEPT_PALETTES.get(deptno, ("#1e293b", "#6366f1", "#e2e8f0"))
    img = Image.new("RGB", (w, h), bg_dark)
    draw = ImageDraw.Draw(img)

    # Subtle radial-like layered circles
    draw.ellipse((-40, -40, 220, 220), fill=accent)
    draw.ellipse((120, 120, 310, 310), fill=bg_dark)

    # Inner badge circle
    draw.ellipse((28, 28, 228, 228), fill="#0f172a", outline=accent, width=5)

    initials = name[:2].upper()
    try:
        font_big = ImageFont.truetype("arialbd.ttf", 74)
        font_sub = ImageFont.truetype("arial.ttf", 18)
    except Exception:
        font_big = ImageFont.load_default()
        font_sub = ImageFont.load_default()

    bbox = draw.textbbox((0, 0), initials, font=font_big)
    tw, th = bbox[2] - bbox[0], bbox[3] - bbox[1]
    draw.text(((w - tw) / 2, 72), initials, fill="#f8fafc", font=font_big)

    label = job[:12]
    sbbox = draw.textbbox((0, 0), label, font=font_sub)
    sw = sbbox[2] - sbbox[0]
    draw.text(((w - sw) / 2, 168), label, fill=light, font=font_sub)

    img.save(out_path, format="JPEG", quality=92)


def main():
    with open(DATA_DIR / "emp.csv", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            out = IMG_DIR / row["img"].strip()
            create_avatar(row["ename"], row["job"], row["deptno"], out)
            print(f"Generated {out.name}")

    expenses = []
    with open(DATA_DIR / "expenses.csv", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            expenses.append({
                "expense_id": row["expense_id"],
                "empno": int(row["empno"]),
                "deptno": int(row["deptno"]),
                "category": row["category"],
                "amount": float(row["amount"]),
                "currency": row["currency"],
                "expense_date": row["expense_date"],
                "payment_method": row["payment_method"],
                "status": row["status"],
                "description": row["description"],
                "source_system": "EC2-1:MongoDB",
            })

    json_path = DATA_DIR / "expenses.json"
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(expenses, f, indent=2)
    print(f"Exported {len(expenses)} documents to {json_path.name}")


if __name__ == "__main__":
    main()
