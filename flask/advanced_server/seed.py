from __future__ import annotations

from app import app, db, Item


SAMPLE_ITEMS = [
    {"name": "Notebook", "description": "200-page lined notebook", "price": 4.99, "category": "Office"},
    {"name": "Pen", "description": "Blue gel pen", "price": 1.49, "category": "Office"},
    {"name": "Mug", "description": "Ceramic coffee mug", "price": 7.99, "category": "Kitchen"},
    {"name": "Headphones", "description": "Over-ear, noise-isolating", "price": 29.99, "category": "Electronics"},
    {"name": "Keyboard", "description": "Mechanical, brown switches", "price": 59.99, "category": "Electronics"},
    {"name": "Mouse", "description": "Wireless optical mouse", "price": 19.99, "category": "Electronics"},
    {"name": "Monitor", "description": "24-inch IPS display", "price": 149.99, "category": "Electronics"},
    {"name": "Laptop Stand", "description": "Aluminum adjustable stand", "price": 39.99, "category": "Office"},
    {"name": "Phone Charger", "description": "20W USB-C fast charger", "price": 14.99, "category": "Electronics"},
    {"name": "USB-C Cable", "description": "1m braided cable", "price": 9.99, "category": "Electronics"},
    {"name": "HDMI Cable", "description": "2m 4K HDMI 2.0", "price": 12.99, "category": "Electronics"},
    {"name": "Backpack", "description": "Water-resistant laptop backpack", "price": 49.99, "category": "Accessories"},
    {"name": "Water Bottle", "description": "Insulated stainless steel", "price": 24.99, "category": "Accessories"},
    {"name": "Sticky Notes", "description": "Assorted colors, 100 sheets", "price": 3.49, "category": "Office"},
    {"name": "Stapler", "description": "Full-strip desk stapler", "price": 8.99, "category": "Office"},
    {"name": "Paper Clips", "description": "100 pack, medium", "price": 2.49, "category": "Office"},
    {"name": "Desk Lamp", "description": "LED with adjustable arm", "price": 34.99, "category": "Home"},
    {"name": "Chair Cushion", "description": "Memory foam seat cushion", "price": 29.99, "category": "Home"},
    {"name": "Mouse Pad", "description": "Large desk mat", "price": 15.99, "category": "Office"},
    {"name": "External SSD", "description": "Portable 1TB USB-C", "price": 119.99, "category": "Electronics"},
    {"name": "External HDD", "description": "Portable 2TB USB 3.0", "price": 69.99, "category": "Electronics"},
    {"name": "Webcam", "description": "1080p with privacy cover", "price": 39.99, "category": "Electronics"},
    {"name": "Microphone", "description": "USB condenser mic", "price": 59.99, "category": "Electronics"},
    {"name": "Tripod", "description": "Mini desktop tripod", "price": 16.99, "category": "Accessories"},
    {"name": "USB Hub", "description": "4-port USB 3.0 hub", "price": 17.99, "category": "Electronics"},
    {"name": "Ethernet Cable", "description": "5m Cat6", "price": 7.99, "category": "Electronics"},
    {"name": "Wi‑Fi Router", "description": "Dual-band AC router", "price": 79.99, "category": "Electronics"},
]

# Additional bulk catalog items across common webshop categories
SAMPLE_ITEMS += [
    # Electronics
    {"name": "Smartphone Case", "description": "Shockproof TPU, black", "price": 12.99, "category": "Electronics"},
    {"name": "Screen Protector", "description": "Tempered glass 2-pack", "price": 9.49, "category": "Electronics"},
    {"name": "Bluetooth Speaker", "description": "Portable, 10h battery", "price": 39.99, "category": "Electronics"},
    {"name": "Power Bank", "description": "10000mAh slim", "price": 24.99, "category": "Electronics"},
    {"name": "Smartwatch", "description": "Fitness tracking, black", "price": 99.99, "category": "Electronics"},
    {"name": "Action Camera", "description": "4K waterproof", "price": 129.99, "category": "Electronics"},
    {"name": "Laptop Sleeve", "description": "13-14 inch neoprene", "price": 17.99, "category": "Electronics"},
    {"name": "VR Headset", "description": "Standalone, 128GB", "price": 299.00, "category": "Electronics"},
    {"name": "Gaming Mouse", "description": "RGB, 7 buttons", "price": 29.99, "category": "Electronics"},
    {"name": "Gaming Keyboard", "description": "RGB mechanical", "price": 79.99, "category": "Electronics"},

    # Home & Kitchen
    {"name": "Chef Knife", "description": "8-inch stainless steel", "price": 34.99, "category": "Kitchen"},
    {"name": "Cutting Board", "description": "Bamboo, medium", "price": 15.99, "category": "Kitchen"},
    {"name": "Spice Rack", "description": "12-jar rotating", "price": 29.99, "category": "Kitchen"},
    {"name": "Air Fryer", "description": "3.5L digital", "price": 89.99, "category": "Kitchen"},
    {"name": "Electric Kettle", "description": "1.7L auto shut-off", "price": 24.99, "category": "Kitchen"},
    {"name": "Nonstick Pan", "description": "28cm, PFOA-free", "price": 22.99, "category": "Kitchen"},
    {"name": "Bed Pillow", "description": "Hypoallergenic, medium", "price": 19.99, "category": "Home"},
    {"name": "Duvet Cover", "description": "Queen, cotton", "price": 39.99, "category": "Home"},
    {"name": "Weighted Blanket", "description": "6.8kg, gray", "price": 69.99, "category": "Home"},
    {"name": "Laundry Basket", "description": "Foldable fabric", "price": 16.99, "category": "Home"},

    # Beauty & Personal Care
    {"name": "Shampoo", "description": "Sulfate-free, 300ml", "price": 8.99, "category": "Beauty"},
    {"name": "Conditioner", "description": "Moisturizing, 300ml", "price": 8.99, "category": "Beauty"},
    {"name": "Face Wash", "description": "Gentle foaming, 150ml", "price": 7.99, "category": "Beauty"},
    {"name": "Moisturizer", "description": "SPF 30, 50ml", "price": 12.99, "category": "Beauty"},
    {"name": "Lip Balm", "description": "Mint, 4.3g", "price": 2.99, "category": "Beauty"},
    {"name": "Hand Cream", "description": "Shea butter, 75ml", "price": 4.99, "category": "Beauty"},

    # Sports & Outdoors
    {"name": "Yoga Mat", "description": "6mm, non-slip", "price": 23.99, "category": "Sports"},
    {"name": "Dumbbell Set", "description": "2x5kg neoprene", "price": 39.99, "category": "Sports"},
    {"name": "Jump Rope", "description": "Adjustable speed rope", "price": 9.99, "category": "Sports"},
    {"name": "Bike Pump", "description": "Dual-valve, compact", "price": 17.99, "category": "Sports"},
    {"name": "Camping Lantern", "description": "Rechargeable LED", "price": 24.99, "category": "Outdoors"},
    {"name": "Water Filter Bottle", "description": "650ml, BPA-free", "price": 29.99, "category": "Outdoors"},

    # Toys & Games
    {"name": "Puzzle 1000", "description": "City skyline", "price": 14.99, "category": "Toys"},
    {"name": "Board Game", "description": "Strategy, 2-4 players", "price": 29.99, "category": "Toys"},
    {"name": "Building Blocks", "description": "120 pcs", "price": 19.99, "category": "Toys"},
    {"name": "RC Car", "description": "1:18 scale", "price": 39.99, "category": "Toys"},
    {"name": "Stuffed Bear", "description": "Soft plush, 30cm", "price": 12.99, "category": "Toys"},

    # Books & Media
    {"name": "Novel - Mystery", "description": "Paperback, 320 pages", "price": 9.99, "category": "Books"},
    {"name": "Cookbook", "description": "Healthy recipes", "price": 18.99, "category": "Books"},
    {"name": "Travel Guide", "description": "Europe highlights", "price": 16.99, "category": "Books"},
    {"name": "Notebook Set", "description": "3-pack dotted", "price": 8.49, "category": "Office"},

    # Pet Supplies
    {"name": "Dog Leash", "description": "Reflective, medium", "price": 13.99, "category": "Pets"},
    {"name": "Cat Litter Box", "description": "Hooded, charcoal filter", "price": 29.99, "category": "Pets"},
    {"name": "Pet Brush", "description": "Deshedding tool", "price": 11.99, "category": "Pets"},

    # Automotive
    {"name": "Car Phone Mount", "description": "Dashboard clip", "price": 14.99, "category": "Automotive"},
    {"name": "Microfiber Towels", "description": "6-pack detailing", "price": 9.99, "category": "Automotive"},
    {"name": "Car Vacuum", "description": "Handheld 12V", "price": 29.99, "category": "Automotive"},

    # Office expansion
    {"name": "File Organizer", "description": "5-tier mesh", "price": 21.99, "category": "Office"},
    {"name": "Whiteboard", "description": "60x40cm, dry-erase", "price": 24.99, "category": "Office"},
    {"name": "Markers Set", "description": "Dry-erase 8-pack", "price": 7.99, "category": "Office"},
    {"name": "Binder", "description": "A4 ring binder", "price": 3.99, "category": "Office"},
    {"name": "Printer Paper", "description": "500 sheets A4", "price": 6.49, "category": "Office"},

    # Fashion & Accessories
    {"name": "Beanie", "description": "Knit, charcoal", "price": 12.99, "category": "Accessories"},
    {"name": "Sunglasses", "description": "Polarized, UV400", "price": 19.99, "category": "Accessories"},
    {"name": "Wallet", "description": "Leather bifold", "price": 24.99, "category": "Accessories"},
    {"name": "Belt", "description": "Leather, brown", "price": 17.99, "category": "Accessories"},
    {"name": "Scarf", "description": "Wool blend", "price": 14.99, "category": "Accessories"},
]


def main() -> None:
    with app.app_context():
        db.create_all()
        added = 0
        for it in SAMPLE_ITEMS:
            name = it["name"]
            exists = db.session.scalar(
                db.select(db.func.count()).select_from(Item).where(Item.name == name)
            )
            if not exists:
                db.session.add(Item(**it))
                added += 1
        if added:
            db.session.commit()
        total = db.session.scalar(db.select(db.func.count()).select_from(Item)) or 0
        if added:
            print(f"Added {added} items. Total now {total}.")
        else:
            print(f"No new items added. Total remains {total}.")


if __name__ == "__main__":
    main()
