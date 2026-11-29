"""Deterministic synthetic transaction prices in RUB per product unit."""

import random
from datetime import date, datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from functools import lru_cache

from warehouse_generator.catalog import PRODUCT_BRANDS
CENT = Decimal("0.01")
PRICE_EPOCH = date(2025, 1, 1)
MONTH_FACTORS = (103, 102, 100, 99, 98, 96, 95, 96, 98, 100, 102, 105)

PRODUCT_PRICE_RANGES = {
    "Apples": ("kg", 85, 150), "Bananas": ("kg", 90, 135),
    "Oranges": ("kg", 90, 160), "Tomatoes": ("kg", 100, 190),
    "Potatoes": ("kg", 22, 40),
    "Whole Milk": ("l", 55, 80), "Greek Yogurt": ("kg", 220, 380),
    "Cheddar Cheese": ("kg", 550, 850), "Butter": ("kg", 750, 1100),
    "Eggs": ("pcs", 6, 9),
    "Chicken Breast": ("kg", 260, 390), "Ground Beef": ("kg", 450, 650),
    "Pork Loin": ("kg", 300, 450), "Turkey Breast": ("kg", 380, 550),
    "Pork Sausages": ("kg", 280, 450),
    "Salmon Fillet": ("kg", 1300, 2100), "Cod Fillet": ("kg", 450, 750),
    "Shrimp": ("kg", 650, 1100), "Canned Tuna": ("pcs", 110, 190),
    "Mussels": ("kg", 350, 650),
    "Frozen Peas": ("kg", 140, 230), "Frozen Berries": ("kg", 280, 500),
    "Frozen Pizza": ("pcs", 180, 300), "Frozen Dumplings": ("kg", 250, 450),
    "Frozen Fish Fillets": ("kg", 300, 500),
    "Wheat Bread": ("pcs", 30, 50), "Sourdough Loaf": ("pcs", 60, 100),
    "Croissants": ("pcs", 30, 55), "Bagels": ("pcs", 25, 45),
    "Flour Tortillas": ("pcs", 80, 140),
    "White Rice": ("kg", 65, 110), "Brown Rice": ("kg", 100, 160),
    "Rolled Oats": ("kg", 50, 90), "Quinoa": ("kg", 300, 500),
    "Buckwheat": ("kg", 45, 85),
    "Spaghetti": ("kg", 70, 140), "Penne Pasta": ("kg", 80, 150),
    "Egg Noodles": ("kg", 100, 180), "Lasagna Sheets": ("kg", 200, 350),
    "Couscous": ("kg", 110, 200),
    "Canned Tomatoes": ("pcs", 65, 110), "Canned Chickpeas": ("pcs", 70, 120),
    "Canned Sweet Corn": ("pcs", 60, 100), "Pickled Cucumbers": ("pcs", 90, 160),
    "Canned Peaches": ("pcs", 100, 180),
    "Orange Juice": ("l", 80, 130), "Apple Juice": ("l", 65, 110),
    "Sparkling Water": ("l", 20, 40), "Still Water": ("l", 15, 30),
    "Lemonade": ("l", 40, 75),
    "Ground Coffee": ("kg", 900, 1600), "Coffee Beans": ("kg", 1000, 1800),
    "Black Tea": ("kg", 700, 1400), "Green Tea": ("kg", 800, 1600),
    "Herbal Tea": ("kg", 700, 1500),
    "Tomato Ketchup": ("l", 120, 200), "Mayonnaise": ("l", 120, 200),
    "Dijon Mustard": ("l", 280, 450), "Soy Sauce": ("l", 130, 230),
    "Black Pepper": ("kg", 900, 1600),
    "Olive Oil": ("l", 600, 1000), "Sunflower Oil": ("l", 80, 120),
    "Canola Oil": ("l", 100, 160), "Apple Cider Vinegar": ("l", 130, 230),
    "Balsamic Vinegar": ("l", 350, 650),
    "Milk Chocolate": ("kg", 550, 900), "Dark Chocolate": ("kg", 650, 1100),
    "Gummy Candies": ("kg", 230, 400), "Caramel Candies": ("kg", 180, 320),
    "Wafer Bars": ("kg", 230, 400),
    "Potato Chips": ("kg", 500, 850), "Pretzels": ("kg", 200, 350),
    "Roasted Almonds": ("kg", 650, 1000), "Trail Mix": ("kg", 450, 750),
    "Crackers": ("kg", 150, 280),
    "Infant Formula": ("kg", 1000, 1800), "Baby Cereal": ("kg", 450, 800),
    "Apple Puree": ("pcs", 30, 55), "Vegetable Puree": ("pcs", 35, 65),
    "Baby Biscuits": ("kg", 350, 600),
    "Vegetable Soup": ("pcs", 90, 150), "Chicken Curry": ("pcs", 140, 230),
    "Beef Stew": ("pcs", 160, 260), "Macaroni and Cheese": ("pcs", 110, 180),
    "Lentil Dal": ("pcs", 100, 180),
    "Oat Milk": ("l", 80, 130), "Soy Milk": ("l", 90, 150),
    "Tofu": ("kg", 280, 450), "Tempeh": ("kg", 450, 700),
    "Plant-Based Burger Patties": ("kg", 450, 750),
    "Baking Powder": ("kg", 180, 300), "Dry Yeast": ("kg", 250, 450),
    "Cornstarch": ("kg", 80, 140), "Breadcrumbs": ("kg", 70, 130),
    "Gelatin": ("kg", 700, 1200),
    "Hummus": ("kg", 250, 420), "Potato Salad": ("kg", 150, 250),
    "Coleslaw": ("kg", 120, 220), "Smoked Turkey Slices": ("kg", 600, 950),
    "Sliced Cheese": ("kg", 550, 850),
}


@lru_cache(maxsize=10_000)
def _base_price(seed: int, sku: str, product_name: str, unit_of_measure: str) -> Decimal:
    expected_unit, lower, upper = PRODUCT_PRICE_RANGES[product_name]
    if unit_of_measure != expected_unit:
        raise ValueError(f"price unit mismatch for {product_name}: {unit_of_measure} != {expected_unit}")
    return Decimal(random.Random(f"price:v2:base:{seed}:{sku}:{product_name}").randint(
        lower * 100, upper * 100
    )) / 100


def transaction_price(seed: int, sku: str, occurred_at: datetime,
                      movement_type: str, event_key: str, line_number: int,
                      supplier_code: str | None = None, *, product_name: str,
                      unit_of_measure: str) -> Decimal | None:
    """Freeze the actual operation price; consume no movement-generator RNG state."""
    if movement_type not in ("RECEIPT", "SHIPMENT"):
        return None
    product_name = next((product_name[len(brand) + 1:] for brand in PRODUCT_BRANDS
                         if product_name.startswith(brand + " ")), product_name)
    day = occurred_at.astimezone(timezone.utc).date()
    elapsed_days = Decimal((day - PRICE_EPOCH).days)
    trend = max(Decimal("0.50"), Decimal(1) + elapsed_days * Decimal("0.06") / 365)
    season = Decimal(MONTH_FACTORS[day.month - 1]) / 100
    noise = Decimal(random.Random(
        f"price:v1:deal:{seed}:{event_key}:{line_number}:{sku}"
    ).randint(9700, 10_300)) / 10_000
    if movement_type == "RECEIPT":
        if supplier_code is None:
            raise ValueError("a receipt price requires a supplier code")
        factor = Decimal(random.Random(
            f"price:v1:supplier:{seed}:{supplier_code}"
        ).randint(9500, 10_500)) / 10_000
    else:
        factor = Decimal("1.30")
    return (_base_price(seed, sku, product_name, unit_of_measure) * trend * season * noise * factor).quantize(
        CENT, rounding=ROUND_HALF_UP
    )
