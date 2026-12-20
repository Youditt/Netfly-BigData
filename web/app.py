import sys
from pathlib import Path
from urllib.parse import urlencode

from flask import Flask, abort, jsonify, render_template, request
from pymongo.errors import PyMongoError
from werkzeug.middleware.proxy_fix import ProxyFix

WEB_DIR = str(Path(__file__).resolve().parent)
if WEB_DIR not in sys.path:
    sys.path.insert(0, WEB_DIR)

from db import (
    COLLECTION_NAME,
    DB_NAME,
    MONGO_URI,
    check_connection,
    get_dashboard_data,
    get_release_years,
    get_show_detail,
    get_top_genres,
    search_catalog,
)

app = Flask(__name__)
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_prefix=1)

PROJECT_TITLE = (
    "Implementasi Basis Data NoSQL MongoDB untuk Eksplorasi Data "
    "dan Analisis Tren Rilisan Film serta Serial TV Global"
)


@app.context_processor
def inject_globals():
    """Inject shared metadata into all templates."""
    return {
        "project_title": PROJECT_TITLE,
        "mongo_db_name": DB_NAME,
        "mongo_collection_name": COLLECTION_NAME,
    }


@app.after_request
def add_cache_headers(response):
    """Enable edge CDN and short browser caching on successful read-only HTML views."""
    if request.method == "GET" and response.status_code == 200:
        if request.path.startswith("/api/"):
            response.headers["Cache-Control"] = "no-store"
        else:
            response.headers["Cache-Control"] = "public, max-age=30, s-maxage=120, stale-while-revalidate=300"
    return response


@app.route("/")
def dashboard():
    """Halaman Dashboard: KPI cards dan 4 grafik Chart.js berbasis Aggregation Pipeline."""
    try:
        data = get_dashboard_data()
    except PyMongoError as exc:
        return render_template(
            "dashboard.html",
            active_page="dashboard",
            db_connected=False,
            db_error=str(exc),
            mongo_uri=MONGO_URI,
            data=None,
        )

    return render_template(
        "dashboard.html",
        active_page="dashboard",
        db_connected=True,
        db_error=None,
        mongo_uri=MONGO_URI,
        data=data,
    )


@app.route("/katalog")
def katalog():
    """Halaman Katalog & Pencarian dengan filter dan server-side pagination."""
    query = request.args.get("q", "").strip()
    content_type = request.args.get("type", "").strip()
    release_year = request.args.get("year", "").strip()
    genre = request.args.get("genre", "").strip()

    try:
        page = int(request.args.get("page", 1))
    except ValueError:
        page = 1

    if content_type == "Movie" and not query and not release_year and not genre:
        active_page = "movies"
    elif content_type == "TV Show" and not query and not release_year and not genre:
        active_page = "tv"
    else:
        active_page = "katalog"

    try:
        years = get_release_years()
        genres_list = get_top_genres(limit=20)
        result = search_catalog(
            query=query,
            content_type=content_type,
            release_year=release_year,
            genre=genre,
            page=page,
            per_page=15,
        )
    except PyMongoError as exc:
        return render_template(
            "katalog.html",
            active_page=active_page,
            db_connected=False,
            db_error=str(exc),
            query=query,
            content_type=content_type,
            release_year=release_year,
            genre=genre,
            years=[],
            genres_list=[],
            result=None,
            page_numbers=[],
            current_query_string="",
        )

    current_page = result["current_page"]
    total_pages = result["total_pages"]
    start_p = max(1, current_page - 2)
    end_p = min(total_pages, current_page + 2)
    page_numbers = list(range(start_p, end_p + 1))

    params = {}
    if query:
        params["q"] = query
    if content_type:
        params["type"] = content_type
    if release_year:
        params["year"] = release_year
    if genre:
        params["genre"] = genre
    if current_page > 1:
        params["page"] = current_page
    current_query_string = urlencode(params)

    return render_template(
        "katalog.html",
        active_page=active_page,
        db_connected=True,
        db_error=None,
        query=query,
        content_type=content_type,
        release_year=release_year,
        genre=genre,
        years=years,
        genres_list=genres_list,
        result=result,
        page_numbers=page_numbers,
        current_query_string=current_query_string,
    )


@app.route("/detail/<show_id>")
def detail(show_id: str):
    """Halaman Detail Konten untuk satu dokumen berdasarkan show_id."""
    try:
        item = get_show_detail(show_id)
    except PyMongoError as exc:
        return render_template(
            "detail.html",
            active_page="katalog",
            db_connected=False,
            db_error=str(exc),
            item=None,
            genres=[],
            cast_list=[],
            countries=[],
            back_url="/katalog",
        )

    if item is None:
        abort(404)

    genres = [g.strip() for g in str(item.get("listed_in") or "").split(",") if g.strip()]
    cast_list = [c.strip() for c in str(item.get("cast") or "").split(",") if c.strip()]
    countries = [c.strip() for c in str(item.get("country") or "").split(",") if c.strip()]

    back_query = request.args.get("back", "").strip()
    back_url = f"/katalog?{back_query}" if back_query else "/katalog"

    return render_template(
        "detail.html",
        active_page="katalog",
        db_connected=True,
        db_error=None,
        item=item,
        genres=genres,
        cast_list=cast_list,
        countries=countries,
        back_url=back_url,
    )


@app.route("/api/health")
def health():
    """JSON health endpoint for MongoDB and collection status."""
    connected, err = check_connection()
    if not connected:
        return jsonify({"status": "error", "mongodb": "disconnected", "detail": err}), 503
    data = get_dashboard_data()
    return jsonify(
        {
            "status": "ok",
            "mongodb": "connected",
            "database": DB_NAME,
            "collection": COLLECTION_NAME,
            "total_documents": data["kpis"]["total_content"],
        }
    )


@app.errorhandler(404)
def not_found(_error):
    return (
        render_template(
            "404.html",
            active_page="katalog",
        ),
        404,
    )


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000, debug=True)
