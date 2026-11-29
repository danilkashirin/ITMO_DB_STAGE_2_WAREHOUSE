"""Editable, fictional English-language reference data and its database loader."""

from datetime import datetime, time, timedelta, timezone

import psycopg

from warehouse_generator.models import Catalog, GeneratorConfig, Location

CATEGORIES = (
    "Fresh Produce", "Dairy and Eggs", "Meat and Poultry", "Seafood", "Frozen Foods",
    "Bakery", "Grains and Cereals", "Pasta and Noodles", "Canned and Preserved Foods",
    "Beverages", "Coffee and Tea", "Condiments and Spices", "Oils and Vinegars",
    "Confectionery", "Snacks", "Baby Food", "Ready Meals", "Plant-Based Foods",
    "Cooking Ingredients", "Deli and Prepared Foods",
)

# (product name, category, unit of measure). Names are intentionally synthetic.
PRODUCTS = (
    ("Apples", "Fresh Produce", "kg"), ("Bananas", "Fresh Produce", "kg"),
    ("Oranges", "Fresh Produce", "kg"), ("Tomatoes", "Fresh Produce", "kg"),
    ("Potatoes", "Fresh Produce", "kg"),
    ("Whole Milk", "Dairy and Eggs", "l"), ("Greek Yogurt", "Dairy and Eggs", "kg"),
    ("Cheddar Cheese", "Dairy and Eggs", "kg"), ("Butter", "Dairy and Eggs", "kg"),
    ("Eggs", "Dairy and Eggs", "pcs"),
    ("Chicken Breast", "Meat and Poultry", "kg"), ("Ground Beef", "Meat and Poultry", "kg"),
    ("Pork Loin", "Meat and Poultry", "kg"), ("Turkey Breast", "Meat and Poultry", "kg"),
    ("Pork Sausages", "Meat and Poultry", "kg"),
    ("Salmon Fillet", "Seafood", "kg"), ("Cod Fillet", "Seafood", "kg"),
    ("Shrimp", "Seafood", "kg"), ("Canned Tuna", "Seafood", "pcs"),
    ("Mussels", "Seafood", "kg"),
    ("Frozen Peas", "Frozen Foods", "kg"), ("Frozen Berries", "Frozen Foods", "kg"),
    ("Frozen Pizza", "Frozen Foods", "pcs"), ("Frozen Dumplings", "Frozen Foods", "kg"),
    ("Frozen Fish Fillets", "Frozen Foods", "kg"),
    ("Wheat Bread", "Bakery", "pcs"), ("Sourdough Loaf", "Bakery", "pcs"),
    ("Croissants", "Bakery", "pcs"), ("Bagels", "Bakery", "pcs"),
    ("Flour Tortillas", "Bakery", "pcs"),
    ("White Rice", "Grains and Cereals", "kg"), ("Brown Rice", "Grains and Cereals", "kg"),
    ("Rolled Oats", "Grains and Cereals", "kg"), ("Quinoa", "Grains and Cereals", "kg"),
    ("Buckwheat", "Grains and Cereals", "kg"),
    ("Spaghetti", "Pasta and Noodles", "kg"), ("Penne Pasta", "Pasta and Noodles", "kg"),
    ("Egg Noodles", "Pasta and Noodles", "kg"), ("Lasagna Sheets", "Pasta and Noodles", "kg"),
    ("Couscous", "Pasta and Noodles", "kg"),
    ("Canned Tomatoes", "Canned and Preserved Foods", "pcs"),
    ("Canned Chickpeas", "Canned and Preserved Foods", "pcs"),
    ("Canned Sweet Corn", "Canned and Preserved Foods", "pcs"),
    ("Pickled Cucumbers", "Canned and Preserved Foods", "pcs"),
    ("Canned Peaches", "Canned and Preserved Foods", "pcs"),
    ("Orange Juice", "Beverages", "l"), ("Apple Juice", "Beverages", "l"),
    ("Sparkling Water", "Beverages", "l"), ("Still Water", "Beverages", "l"),
    ("Lemonade", "Beverages", "l"),
    ("Ground Coffee", "Coffee and Tea", "kg"), ("Coffee Beans", "Coffee and Tea", "kg"),
    ("Black Tea", "Coffee and Tea", "kg"), ("Green Tea", "Coffee and Tea", "kg"),
    ("Herbal Tea", "Coffee and Tea", "kg"),
    ("Tomato Ketchup", "Condiments and Spices", "l"),
    ("Mayonnaise", "Condiments and Spices", "l"), ("Dijon Mustard", "Condiments and Spices", "l"),
    ("Soy Sauce", "Condiments and Spices", "l"), ("Black Pepper", "Condiments and Spices", "kg"),
    ("Olive Oil", "Oils and Vinegars", "l"), ("Sunflower Oil", "Oils and Vinegars", "l"),
    ("Canola Oil", "Oils and Vinegars", "l"), ("Apple Cider Vinegar", "Oils and Vinegars", "l"),
    ("Balsamic Vinegar", "Oils and Vinegars", "l"),
    ("Milk Chocolate", "Confectionery", "kg"), ("Dark Chocolate", "Confectionery", "kg"),
    ("Gummy Candies", "Confectionery", "kg"), ("Caramel Candies", "Confectionery", "kg"),
    ("Wafer Bars", "Confectionery", "kg"),
    ("Potato Chips", "Snacks", "kg"), ("Pretzels", "Snacks", "kg"),
    ("Roasted Almonds", "Snacks", "kg"), ("Trail Mix", "Snacks", "kg"),
    ("Crackers", "Snacks", "kg"),
    ("Infant Formula", "Baby Food", "kg"), ("Baby Cereal", "Baby Food", "kg"),
    ("Apple Puree", "Baby Food", "pcs"), ("Vegetable Puree", "Baby Food", "pcs"),
    ("Baby Biscuits", "Baby Food", "kg"),
    ("Vegetable Soup", "Ready Meals", "pcs"), ("Chicken Curry", "Ready Meals", "pcs"),
    ("Beef Stew", "Ready Meals", "pcs"), ("Macaroni and Cheese", "Ready Meals", "pcs"),
    ("Lentil Dal", "Ready Meals", "pcs"),
    ("Oat Milk", "Plant-Based Foods", "l"), ("Soy Milk", "Plant-Based Foods", "l"),
    ("Tofu", "Plant-Based Foods", "kg"), ("Tempeh", "Plant-Based Foods", "kg"),
    ("Plant-Based Burger Patties", "Plant-Based Foods", "kg"),
    ("Baking Powder", "Cooking Ingredients", "kg"), ("Dry Yeast", "Cooking Ingredients", "kg"),
    ("Cornstarch", "Cooking Ingredients", "kg"), ("Breadcrumbs", "Cooking Ingredients", "kg"),
    ("Gelatin", "Cooking Ingredients", "kg"),
    ("Hummus", "Deli and Prepared Foods", "kg"), ("Potato Salad", "Deli and Prepared Foods", "kg"),
    ("Coleslaw", "Deli and Prepared Foods", "kg"), ("Smoked Turkey Slices", "Deli and Prepared Foods", "kg"),
    ("Sliced Cheese", "Deli and Prepared Foods", "kg"),
)

SUPPLIERS = tuple(
    f"{prefix} {suffix}"
    for prefix in ("Northstar", "Green Valley", "Meadow", "Golden Harvest", "Fresh Coast", "Orchard", "Prairie", "Blue River")
    for suffix in ("Foods", "Farm Supply", "Wholesale", "Distribution", "Provisions")
)
WAREHOUSES = (
    ("WH-001", "Central Food Distribution Center"),
    ("WH-002", "Northern Food Distribution Center"),
    ("WH-003", "Southern Food Distribution Center"),
    ("WH-004", "Eastern Food Distribution Center"),
    ("WH-005", "Western Food Distribution Center"),
    ("WH-006", "Riverside Food Warehouse"),
    ("WH-007", "Airport Food Warehouse"),
    ("WH-008", "Harbor Food Warehouse"),
    ("WH-009", "Uptown Food Warehouse"),
    ("WH-010", "Regional Food Warehouse"),
)
STORAGE_LOCATION_NAMES = (
    "Storage Zone A", "Storage Zone B", "Storage Zone C", "Storage Zone D",
)
PRODUCT_BRANDS = ("North Farm", "Meadow Fresh", "Golden Field", "Daily Harvest", "Green Valley")


# Alternative merchandising categories: classification may change, product identity does not.
RECLASSIFICATION_CATEGORIES = {
    "Canned Tuna": ("Seafood", "Canned and Preserved Foods"),
    "Frozen Fish Fillets": ("Frozen Foods", "Seafood"),
    "Frozen Pizza": ("Frozen Foods", "Ready Meals"),
    "Frozen Dumplings": ("Frozen Foods", "Ready Meals"),
    "Oat Milk": ("Plant-Based Foods", "Beverages"),
    "Soy Milk": ("Plant-Based Foods", "Beverages"),
}


def build_catalog(config: GeneratorConfig) -> Catalog:
    skus = tuple(f"SKU-{index:06d}" for index in range(1, config.products + 1))
    product_names = tuple(PRODUCTS[index % len(PRODUCTS)][0] for index in range(config.products))
    units_of_measure = tuple(PRODUCTS[index % len(PRODUCTS)][2] for index in range(config.products))
    locations = tuple(
        Location(WAREHOUSES[warehouse_index][0], f"ST-{index + 1:02d}", name)
        for warehouse_index in range(config.warehouses)
        for index, name in enumerate(STORAGE_LOCATION_NAMES)
    )
    suppliers = tuple(f"SUP-{index:03d}" for index in range(1, config.suppliers + 1))
    return Catalog(skus, product_names, units_of_measure, locations, suppliers, len(skus) * len(locations))


def insert_reference_data(cur: psycopg.Cursor, config: GeneratorConfig, catalog: Catalog) -> None:
    reference_time = datetime.combine(config.start_date - timedelta(days=1), time.min, tzinfo=timezone.utc)
    for category in CATEGORIES:
        cur.execute(
            "INSERT INTO warehouse.product_category (name, created_at, modified_at) VALUES (%s, %s, %s)",
            (category, reference_time, reference_time),
        )

    for index, sku in enumerate(catalog.skus):
        name, category, unit = PRODUCTS[index % len(PRODUCTS)]
        brand = PRODUCT_BRANDS[index // len(PRODUCTS) % len(PRODUCT_BRANDS)]
        product_name = f"{brand} {name}"
        cur.execute(
            """INSERT INTO warehouse.product
               (sku, name, category_id, unit_of_measure, is_active, created_at, modified_at)
               VALUES (%s, %s, (SELECT category_id FROM warehouse.product_category WHERE name = %s),
                       %s, true, %s, %s)""",
            (sku, product_name, category, unit, reference_time, reference_time),
        )

    for index, code in enumerate(catalog.suppliers):
        cur.execute(
            "INSERT INTO warehouse.supplier (code, name, created_at, modified_at) VALUES (%s, %s, %s, %s)",
            (code, SUPPLIERS[index], reference_time, reference_time),
        )

    for code, name in WAREHOUSES[: config.warehouses]:
        cur.execute(
            "INSERT INTO warehouse.warehouse (code, name, created_at, modified_at) VALUES (%s, %s, %s, %s)",
            (code, name, reference_time, reference_time),
        )
        location_rows = [
            ("RCV", "Receiving Area", "RECEIVING"),
            *((f"ST-{index + 1:02d}", storage_name, "STORAGE")
              for index, storage_name in enumerate(STORAGE_LOCATION_NAMES)),
            ("SHP", "Shipping Area", "SHIPPING"),
        ]
        for location_code, location_name, location_type in location_rows:
            cur.execute(
                """INSERT INTO warehouse.storage_location
                   (warehouse_id, code, name, location_type, created_at, modified_at)
                   SELECT warehouse_id, %s, %s, %s, %s, %s
                   FROM warehouse.warehouse WHERE code = %s""",
                (location_code, location_name, location_type, reference_time, reference_time, code),
            )
