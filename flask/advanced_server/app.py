from __future__ import annotations

import os
from datetime import datetime
from typing import List

from flask import Flask, render_template, request, jsonify, abort
from flask_sqlalchemy import SQLAlchemy
from sqlalchemy import text


app = Flask(__name__)
# Ensure instance folder exists and use it for the SQLite DB file
os.makedirs(app.instance_path, exist_ok=True)
default_sqlite = "sqlite:///" + os.path.join(app.instance_path, "app.db")
app.config["SQLALCHEMY_DATABASE_URI"] = os.getenv("DATABASE_URL", default_sqlite)
app.config["SQLALCHEMY_TRACK_MODIFICATIONS"] = False
app.config["SECRET_KEY"] = os.getenv("SECRET_KEY", "dev")

db = SQLAlchemy(app)


class Item(db.Model):
    __tablename__ = "items"

    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String(120), nullable=False, index=True)
    description = db.Column(db.Text, nullable=True)
    price = db.Column(db.Float, nullable=False, default=0.0)
    created_at = db.Column(db.DateTime, nullable=False, default=datetime.utcnow, index=True)
    category = db.Column(db.String(64), nullable=True, index=True)

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "description": self.description,
            "price": self.price,
            "created_at": self.created_at.isoformat(),
            "category": self.category,
        }


def ensure_db_schema() -> None:
    # Create tables if missing
    db.create_all()
    # Ensure 'category' column exists for older DBs
    info = db.session.execute(text("PRAGMA table_info(items)")).all()
    col_names = {row[1] for row in info}
    if "category" not in col_names:
        db.session.execute(text("ALTER TABLE items ADD COLUMN category VARCHAR(64)"))
        # Optional index for category filtering
        db.session.execute(text("CREATE INDEX IF NOT EXISTS ix_items_category ON items (category)"))
        db.session.commit()


@app.route("/")
def index():
    total = db.session.scalar(db.select(db.func.count()).select_from(Item)) or 0
    recent: List[Item] = db.session.execute(
        db.select(Item).order_by(Item.created_at.desc()).limit(5)
    ).scalars().all()
    return render_template("index.html", total=total, recent=recent)


@app.route("/items")
def items():
    q = request.args.get("q", "").strip()
    stmt = db.select(Item).order_by(Item.created_at.desc())
    if q:
        like = f"%{q}%"
        stmt = stmt.where(db.or_(Item.name.ilike(like), Item.description.ilike(like)))
    rows: List[Item] = db.session.execute(stmt).scalars().all()
    categories = db.session.execute(
        db.select(Item.category).distinct().where(Item.category.is_not(None)).order_by(Item.category.asc())
    ).scalars().all()
    return render_template("items.html", items=rows, q=q, categories=categories)


@app.route("/items/<int:item_id>")
def item_detail(item_id: int):
    item = db.session.get(Item, item_id)
    if not item:
        abort(404)
    return render_template("detail.html", item=item)



@app.route("/api/items")
def api_items():
    rows: List[Item] = db.session.execute(db.select(Item).order_by(Item.id.asc())).scalars().all()
    return jsonify([r.to_dict() for r in rows])


@app.route("/healthz")
def healthz():
    return {"status": "ok"}


@app.route("/about")
def about():
    return render_template("about.html")


@app.route("/stats")
def stats():
    total = db.session.scalar(db.select(db.func.count()).select_from(Item)) or 0
    avg_price = db.session.scalar(db.select(db.func.avg(Item.price))) or 0.0
    by_category = db.session.execute(
        db.select(Item.category, db.func.count()).group_by(Item.category).order_by(db.func.count().desc())
    ).all()
    return render_template("stats.html", total=total, avg_price=avg_price, by_category=by_category)


@app.route("/categories")
def categories():
    cats = db.session.execute(
        db.select(Item.category).distinct().where(Item.category.is_not(None)).order_by(Item.category.asc())
    ).scalars().all()
    return render_template("categories.html", categories=cats)


@app.route("/category/<string:name>")
def category_view(name: str):
    items = db.session.execute(
        db.select(Item).where(Item.category == name).order_by(Item.created_at.desc())
    ).scalars().all()
    return render_template("category.html", name=name, items=items)


@app.route("/api")
def api_docs():
    return render_template("api.html")


with app.app_context():
    ensure_db_schema()

if __name__ == "__main__":
    app.run(debug=True)
