from __future__ import annotations

from app import app, ensure_db_schema


def main() -> None:
    with app.app_context():
        ensure_db_schema()
        print("Schema ensured (columns/indexes added if missing).")


if __name__ == "__main__":
    main()
