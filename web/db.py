import os
import re
import threading
import time
from typing import Any

from pymongo import ASCENDING, MongoClient
from pymongo.collection import Collection
from pymongo.errors import PyMongoError

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
DB_NAME = os.getenv("MONGO_DB", "db_bigdata_netflix")
COLLECTION_NAME = os.getenv("MONGO_COLLECTION", "netflix_catalog")

_client: MongoClient | None = None
_cache_lock = threading.Lock()
_cache_store: dict[str, tuple[float, Any]] = {}
CACHE_TTL_SECONDS = 300
MAX_DETAIL_CACHE_ITEMS = 500


def _cache_get(key: str) -> Any | None:
    now = time.monotonic()
    with _cache_lock:
        entry = _cache_store.get(key)
        if not entry:
            return None
        expires_at, value = entry
        if now >= expires_at:
            _cache_store.pop(key, None)
            return None
        return value


def _cache_set(key: str, value: Any, ttl: int = CACHE_TTL_SECONDS) -> None:
    with _cache_lock:
        if len(_cache_store) >= MAX_DETAIL_CACHE_ITEMS:
            # Drop oldest entries when cache grows beyond cap.
            oldest_keys = list(_cache_store.keys())[:100]
            for old_key in oldest_keys:
                _cache_store.pop(old_key, None)
        _cache_store[key] = (time.monotonic() + ttl, value)


def get_client() -> MongoClient:
    """Return a shared MongoClient instance."""
    global _client
    if _client is None:
        _client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    return _client


def get_collection() -> Collection:
    """Return the netflix_catalog MongoDB collection."""
    return get_client()[DB_NAME][COLLECTION_NAME]


def ensure_indexes(collection: Collection) -> None:
    """Create indexes to keep catalog search, filtering, and detail lookups fast."""
    collection.create_index([("show_id", ASCENDING)], unique=True, background=True)
    collection.create_index([("type", ASCENDING), ("release_year", ASCENDING)], background=True)
    collection.create_index([("title", ASCENDING)], background=True)


def check_connection() -> tuple[bool, str]:
    """Check whether MongoDB is reachable."""
    try:
        client = get_client()
        client.admin.command("ping")
        return True, "Connected"
    except PyMongoError as exc:
        return False, str(exc)


def get_dashboard_data() -> dict[str, Any]:
    """Compute KPI cards and chart datasets using MongoDB Aggregation Pipelines."""
    cached = _cache_get("dashboard_data")
    if cached is not None:
        return cached

    col = get_collection()
    total_docs = col.estimated_document_count()

    empty_payload = {
        "has_data": False,
        "kpis": {
            "total_content": 0,
            "total_movies": 0,
            "total_tv_shows": 0,
            "total_countries": 0,
        },
        "type_distribution": {"labels": ["Movie", "TV Show"], "counts": [0, 0]},
        "release_trend": {"years": [], "totals": [], "movies": [], "tv_shows": []},
        "top_countries": {"labels": [], "counts": []},
        "rating_distribution": {"labels": [], "counts": []},
        "top_genres": [],
        "featured": None,
        "recent_movies": [],
        "recent_tv_shows": [],
    }

    if total_docs == 0:
        return empty_payload

    # 1. Type breakdown & total counts via Aggregation Pipeline
    type_pipeline = [
        {"$group": {"_id": "$type", "count": {"$sum": 1}}},
        {"$sort": {"count": -1}},
    ]
    type_results = list(col.aggregate(type_pipeline))
    type_map = {str(item["_id"]): int(item["count"]) for item in type_results if item.get("_id")}
    total_movies = type_map.get("Movie", 0)
    total_tv_shows = type_map.get("TV Show", 0)

    # 2. Country aggregation (split comma-separated countries) for Total Countries & Top 5
    country_pipeline = [
        {"$match": {"country": {"$nin": [None, ""]}}},
        {"$project": {"countries": {"$split": [{"$toString": "$country"}, ","]}}},
        {"$unwind": "$countries"},
        {"$project": {"country": {"$trim": {"input": "$countries"}}}},
        {"$match": {"country": {"$ne": ""}}},
        {"$group": {"_id": "$country", "count": {"$sum": 1}}},
        {"$sort": {"count": -1, "_id": 1}},
        {
            "$facet": {
                "total_countries": [{"$count": "total"}],
                "top_5": [{"$limit": 5}],
            }
        },
    ]
    country_facet = list(col.aggregate(country_pipeline))
    total_countries = 0
    top_countries = []
    if country_facet:
        tc_list = country_facet[0].get("total_countries", [])
        if tc_list:
            total_countries = int(tc_list[0].get("total", 0))
        top_countries = country_facet[0].get("top_5", [])

    # 3. Release year trend (last 15 years available in the dataset)
    trend_pipeline = [
        {
            "$project": {
                "year": {
                    "$convert": {
                        "input": "$release_year",
                        "to": "int",
                        "onError": None,
                        "onNull": None,
                    }
                },
                "type": "$type",
            }
        },
        {"$match": {"year": {"$ne": None}}},
        {
            "$group": {
                "_id": "$year",
                "total": {"$sum": 1},
                "movies": {"$sum": {"$cond": [{"$eq": ["$type", "Movie"]}, 1, 0]}},
                "tv_shows": {"$sum": {"$cond": [{"$eq": ["$type", "TV Show"]}, 1, 0]}},
            }
        },
        {"$sort": {"_id": -1}},
        {"$limit": 15},
        {"$sort": {"_id": 1}},
    ]
    trend_results = list(col.aggregate(trend_pipeline))

    # 4. Rating distribution (exclude empty values and stray duration strings)
    rating_pipeline = [
        {
            "$match": {
                "rating": {
                    "$nin": [None, ""],
                    "$not": {"$regex": r"(min|season)", "$options": "i"},
                }
            }
        },
        {"$group": {"_id": "$rating", "count": {"$sum": 1}}},
        {"$sort": {"count": -1, "_id": 1}},
        {"$limit": 12},
    ]
    rating_results = list(col.aggregate(rating_pipeline))

    # 5. Top genres via Aggregation Pipeline ($split + $unwind)
    genre_pipeline = [
        {"$match": {"listed_in": {"$nin": [None, ""]}}},
        {"$project": {"genres": {"$split": [{"$toString": "$listed_in"}, ","]}}},
        {"$unwind": "$genres"},
        {"$project": {"genre": {"$trim": {"input": "$genres"}}}},
        {"$match": {"genre": {"$ne": ""}}},
        {"$group": {"_id": "$genre", "count": {"$sum": 1}}},
        {"$sort": {"count": -1, "_id": 1}},
        {"$limit": 8},
    ]
    top_genres = [
        {"name": str(item["_id"]), "count": int(item["count"])}
        for item in col.aggregate(genre_pipeline)
    ]

    card_projection = {
        "_id": 0,
        "show_id": 1,
        "type": 1,
        "title": 1,
        "country": 1,
        "release_year": 1,
        "rating": 1,
        "duration": 1,
        "listed_in": 1,
        "description": 1,
    }
    featured_priority = [
        "Inception",
        "The Matrix",
        "Enola Holmes",
        "Bird Box",
        "The Irishman",
        "Spider-Man 3",
        "The Conjuring",
        "Kung Fu Panda",
    ]
    featured_candidates = {
        doc["title"]: doc
        for doc in col.find(
            {
                "title": {"$in": featured_priority},
                "type": "Movie",
                "description": {"$nin": [None, ""]},
            },
            card_projection,
        )
    }
    featured = next(
        (featured_candidates[t] for t in featured_priority if t in featured_candidates),
        None,
    )
    if featured is None:
        featured = col.find_one(
            {"description": {"$nin": [None, ""]}},
            card_projection,
            sort=[("release_year", -1), ("title", ASCENDING)],
        )
    recent_movies = list(
        col.find({"type": "Movie"}, card_projection)
        .sort([("release_year", -1), ("title", ASCENDING)])
        .limit(5)
    )
    recent_tv_shows = list(
        col.find({"type": "TV Show"}, card_projection)
        .sort([("release_year", -1), ("title", ASCENDING)])
        .limit(5)
    )

    payload = {
        "has_data": True,
        "kpis": {
            "total_content": total_docs,
            "total_movies": total_movies,
            "total_tv_shows": total_tv_shows,
            "total_countries": total_countries,
        },
        "type_distribution": {
            "labels": ["Movie", "TV Show"],
            "counts": [total_movies, total_tv_shows],
        },
        "release_trend": {
            "years": [int(item["_id"]) for item in trend_results],
            "totals": [int(item["total"]) for item in trend_results],
            "movies": [int(item["movies"]) for item in trend_results],
            "tv_shows": [int(item["tv_shows"]) for item in trend_results],
        },
        "top_countries": {
            "labels": [str(item["_id"]) for item in top_countries],
            "counts": [int(item["count"]) for item in top_countries],
        },
        "rating_distribution": {
            "labels": [str(item["_id"]) for item in rating_results],
            "counts": [int(item["count"]) for item in rating_results],
        },
        "top_genres": top_genres,
        "featured": featured,
        "recent_movies": recent_movies,
        "recent_tv_shows": recent_tv_shows,
    }
    _cache_set("dashboard_data", payload)
    return payload


def get_release_years() -> list[int]:
    """Return sorted distinct release years (descending) for the catalog filter dropdown."""
    cached = _cache_get("release_years")
    if cached is not None:
        return cached

    col = get_collection()
    pipeline = [
        {
            "$project": {
                "year": {
                    "$convert": {
                        "input": "$release_year",
                        "to": "int",
                        "onError": None,
                        "onNull": None,
                    }
                }
            }
        },
        {"$match": {"year": {"$ne": None}}},
        {"$group": {"_id": "$year"}},
        {"$sort": {"_id": -1}},
    ]
    years = [int(item["_id"]) for item in col.aggregate(pipeline)]
    if years:
        _cache_set("release_years", years)
    return years


def get_top_genres(limit: int = 10) -> list[str]:
    """Return top genre names split from listed_in for catalog filter pills."""
    cache_key = f"top_genres:{limit}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached

    col = get_collection()
    pipeline = [
        {"$match": {"listed_in": {"$nin": [None, ""]}}},
        {"$project": {"genres": {"$split": [{"$toString": "$listed_in"}, ","]}}},
        {"$unwind": "$genres"},
        {"$project": {"genre": {"$trim": {"input": "$genres"}}}},
        {"$match": {"genre": {"$ne": ""}}},
        {"$group": {"_id": "$genre", "count": {"$sum": 1}}},
        {"$sort": {"count": -1, "_id": 1}},
        {"$limit": limit},
    ]
    genres = [str(item["_id"]) for item in col.aggregate(pipeline)]
    if genres:
        _cache_set(cache_key, genres)
    return genres


def search_catalog(
    query: str = "",
    content_type: str = "",
    release_year: str = "",
    genre: str = "",
    page: int = 1,
    per_page: int = 15,
) -> dict[str, Any]:
    """Search and paginate the catalog with server-side MongoDB queries."""
    cache_key = f"search:{query.strip()}|{content_type}|{release_year.strip()}|{genre.strip()}|{page}|{per_page}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached

    col = get_collection()
    mongo_filter: dict[str, Any] = {}

    if query.strip():
        escaped = re.escape(query.strip())
        mongo_filter["title"] = {"$regex": escaped, "$options": "i"}

    if content_type in {"Movie", "TV Show"}:
        mongo_filter["type"] = content_type

    if genre.strip():
        escaped_genre = re.escape(genre.strip())
        mongo_filter["listed_in"] = {"$regex": escaped_genre, "$options": "i"}

    if release_year.strip():
        try:
            year_int = int(release_year.strip())
            mongo_filter["release_year"] = {"$in": [year_int, str(year_int)]}
        except ValueError:
            pass

    if not mongo_filter:
        total_items = col.estimated_document_count()
    else:
        total_items = col.count_documents(mongo_filter)

    total_pages = max(1, (total_items + per_page - 1) // per_page)
    current_page = max(1, min(page, total_pages))
    skip = (current_page - 1) * per_page

    projection = {
        "_id": 0,
        "show_id": 1,
        "type": 1,
        "title": 1,
        "country": 1,
        "release_year": 1,
        "rating": 1,
        "listed_in": 1,
    }

    rows = list(
        col.find(mongo_filter, projection)
        .sort([("release_year", -1), ("title", ASCENDING)])
        .skip(skip)
        .limit(per_page)
    )

    result = {
        "rows": rows,
        "total_items": total_items,
        "total_pages": total_pages,
        "current_page": current_page,
        "per_page": per_page,
        "start_index": skip + 1 if total_items > 0 else 0,
        "end_index": min(skip + per_page, total_items),
    }
    if total_items > 0:
        _cache_set(cache_key, result, ttl=120)
    return result


def get_show_detail(show_id: str) -> dict[str, Any] | None:
    """Fetch a single Netflix title document by show_id."""
    cache_key = f"detail:{show_id}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached

    col = get_collection()
    doc = col.find_one({"show_id": show_id}, {"_id": 0})
    if doc is not None:
        _cache_set(cache_key, doc)
    return doc
