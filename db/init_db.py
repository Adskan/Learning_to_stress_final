#!/usr/bin/env python3
import os
import sys
import importlib.util

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

try:
    app_module_path = os.path.join(PROJECT_ROOT, "flask", "advanced_server", "app.py")
    spec = importlib.util.spec_from_file_location("flask_app", app_module_path)
    flask_app = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(flask_app)
    
    app = flask_app.app
    db = flask_app.db
    try:
        Item = flask_app.Item
    except Exception:
        Item = None
except Exception as e:
    print(f"Failed to import app/db: {e}")
    sys.exit(1)


def ensure_instance_dir():
    instance_path = os.path.join(
        PROJECT_ROOT,
        "images",
        "flask",
        "advanced_server",
        "instance",
    )
    os.makedirs(instance_path, exist_ok=True)
    return instance_path


def create_tables_and_seed():
    ensure_instance_dir()
    with app.app_context():
        db.create_all()
        print("DB tables created.")

        if Item is not None:
            count = db.session.query(Item).count()
            if count == 0:
                db.session.add_all([
                    Item(name="Item A", price=10.0),
                    Item(name="Item B", price=12.5),
                    Item(name="Item C", price=7.5),
                ])
                db.session.commit()
                print("Seeded initial items (A, B, C).")
            else:
                print(f"Items already present: {count}")
        else:
            print("No Item model found; skipping seed.")


if __name__ == "__main__":
    create_tables_and_seed()
    print("Initialization complete.")