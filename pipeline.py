"""IMDb Movie Knowledge Graph enrichment pipeline.

Fetches IMDb movie pages (with local cache), enriches them via Wikidata SPARQL
and a local MovieLens RDF/collaborative-filtering engine, injects Schema.org
Microdata (Movie + Product), extracts and validates a unified Turtle RDF graph,
runs analytical SPARQL use cases, and generates both an interactive PyVis graph
and a standalone HTML portal.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import csv
import html as html_lib
import json
import math
import re
import shutil
import ssl
import time
import urllib.request
import zipfile
from collections import Counter, defaultdict
from html import unescape
from io import BytesIO
from pathlib import Path

import certifi
import extruct
from bs4 import BeautifulSoup
from PIL import Image, ImageOps
from playwright.async_api import async_playwright
from pyvis.network import Network
from rdflib import BNode, Graph, Literal, Namespace, URIRef
from rdflib.namespace import RDF, XSD
from SPARQLWrapper import JSON, SPARQLWrapper

DEFAULT_PROJECT_NAME = "tarantino"
DEFAULT_MOVIE_URLS = [
    "https://www.imdb.com/title/tt0105236/",  # Reservoir Dogs (1992)
    "https://www.imdb.com/title/tt0110912/",  # Pulp Fiction (1994)
    "https://www.imdb.com/title/tt0266697/",  # Kill Bill: Vol. 1 (2003)
    "https://www.imdb.com/title/tt0361748/",  # Inglourious Basterds (2009)
    "https://www.imdb.com/title/tt1853728/",  # Django Unchained (2012)
]

BASE_DIR = Path(__file__).resolve().parent
CACHE_DIR = BASE_DIR / "cache"
PROFILE_DIR = BASE_DIR / "browser_profile"
WIKIDATA_CACHE_DIR = CACHE_DIR / "wikidata"
MOVIELENS_DIR = CACHE_DIR / "movielens"
POSTERS_DIR = CACHE_DIR / "posters"
OUTPUT_DIR = BASE_DIR / "output"
ANNOTATED_DIR = OUTPUT_DIR / "annotated"
RDF_DIR = OUTPUT_DIR / "rdf"

MOVIELENS_URL = "https://files.grouplens.org/datasets/movielens/ml-latest-small.zip"
MOVIELENS_ZIP = MOVIELENS_DIR / "ml-latest-small.zip"

WIKIDATA_ENDPOINT = "https://query.wikidata.org/sparql"
WIKIDATA_USER_AGENT = (
    "IMDbMovieKGProject/1.0 "
    "(https://github.com/kMilos123/KG_IMDB_Project_333094) "
    "Python-SPARQLWrapper"
)

SCHEMA = Namespace("https://schema.org/")
KG = Namespace("https://example.org/kg/ontology#")
URL_PROPS = {"url", "sameAs", "image"}

SPARQL_MOVIES_TEMPLATE = """
SELECT DISTINCT ?imdbId ?item ?director ?directorLabel ?pubDate ?awardLabel ?budget ?boxOffice ?wikipediaUrl WHERE {
  VALUES ?imdbId { __IMDB_VALUES__ }

  ?item wdt:P345 ?imdbId .

  OPTIONAL { ?item wdt:P57 ?director . }
  OPTIONAL { ?item wdt:P577 ?pubDate . }
  OPTIONAL { ?item wdt:P166 ?award . }
  OPTIONAL { ?item wdt:P2130 ?budget . }
  OPTIONAL { ?item wdt:P2142 ?boxOffice . }

  OPTIONAL {
    ?wikipediaUrl schema:about ?item ;
                  schema:isPartOf <https://en.wikipedia.org/> .
  }

  SERVICE wikibase:label { bd:serviceParam wikibase:language "en,mul" . }
}
"""

KG_TOOLTIP_CSS = """
<style id="kg-enrichment-styles">
  .kg-title-badge {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    margin-left: 12px;
    padding: 4px 10px;
    font-family: Roboto, Helvetica, Arial, sans-serif;
    font-size: 13px;
    font-weight: 700;
    letter-spacing: 0.3px;
    color: #121212;
    background: #f5c518;
    border-radius: 6px;
    cursor: pointer;
    vertical-align: middle;
    box-shadow: 0 2px 8px rgba(0, 0, 0, 0.35);
    transition: transform 0.15s ease, background-color 0.15s ease;
  }
  .kg-title-badge:hover { background: #ffd54f; transform: translateY(-1px); }
  .kg-hover-anchor { position: relative; display: inline-block; }
  .kg-hover-anchor::after { content: ""; position: absolute; left: 0; top: 100%; width: 100%; height: 14px; }
  .kg-tooltip-card {
    position: absolute;
    top: calc(100% + 10px);
    left: 0;
    z-index: 99999;
    width: 560px;
    max-width: 92vw;
    max-height: 78vh;
    overflow-y: auto;
    padding: 18px 20px;
    background: #181818;
    color: #f3f4f6;
    border: 1px solid #383838;
    border-top: 3px solid #f5c518;
    border-radius: 10px;
    box-shadow: 0 18px 40px rgba(0, 0, 0, 0.75);
    font-family: Roboto, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
    font-size: 13px;
    line-height: 1.45;
    text-align: left;
    opacity: 0;
    visibility: hidden;
    transform: translateY(6px);
    transition: opacity 0.18s ease, transform 0.18s ease, visibility 0.18s;
  }
  .kg-hover-anchor:hover .kg-tooltip-card,
  .kg-hover-anchor:focus-within .kg-tooltip-card,
  .kg-tooltip-card.kg-pinned { opacity: 1; visibility: visible; transform: translateY(0); }
  .kg-card-header { display: flex; justify-content: space-between; align-items: center; padding-bottom: 10px; margin-bottom: 12px; border-bottom: 1px solid #2e2e2e; }
  .kg-card-title { font-size: 15px; font-weight: 700; color: #f5c518; }
  .kg-pin-btn { background: #2a2a2a; color: #d1d5db; border: 1px solid #444; border-radius: 5px; padding: 2px 8px; font-size: 11px; cursor: pointer; }
  .kg-pin-btn:hover { background: #3a3a3a; color: #fff; }
  .kg-section { margin-bottom: 13px; }
  .kg-section-label { font-size: 11px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.7px; color: #9ca3af; margin-bottom: 6px; }
  .kg-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 8px 14px; background: #222222; padding: 10px 12px; border-radius: 7px; }
  .kg-kv span.kg-k { color: #9ca3af; display: block; font-size: 11px; }
  .kg-kv span.kg-v { color: #ffffff; font-weight: 600; }
  .kg-pills { display: flex; flex-wrap: wrap; gap: 6px; }
  .kg-pill { background: #292929; color: #fde68a; border: 1px solid #4b3f1d; padding: 2px 9px; border-radius: 999px; font-size: 12px; }
  .kg-links { display: flex; gap: 10px; flex-wrap: wrap; margin-top: 6px; }
  .kg-ext-link { color: #60a5fa !important; text-decoration: none; font-weight: 600; font-size: 12px; }
  .kg-ext-link:hover { text-decoration: underline; }
  .kg-sim-list { list-style: none; margin: 0; padding: 0; display: flex; flex-direction: column; gap: 7px; }
  .kg-sim-item { background: #222222; padding: 8px 10px; border-radius: 6px; border-left: 3px solid #f5c518; }
  .kg-sim-top { display: flex; justify-content: space-between; align-items: baseline; gap: 8px; }
  .kg-sim-link { color: #ffffff !important; font-weight: 700; text-decoration: none; }
  .kg-sim-link:hover { color: #f5c518 !important; text-decoration: underline; }
  .kg-sim-score { color: #34d399; font-weight: 700; font-size: 12px; white-space: nowrap; }
  .kg-sim-meta { color: #9ca3af; font-size: 11.5px; margin-top: 2px; }
  .kg-awards-list { margin: 4px 0 0 16px; padding: 0; color: #e5e7eb; font-size: 12px; }
</style>
"""

KG_TOOLTIP_JS = """
<script id="kg-enrichment-script">
  document.addEventListener("DOMContentLoaded", function () {
    const pinBtn = document.getElementById("kg-pin-toggle");
    const card = document.getElementById("kg-tooltip-card");
    if (pinBtn && card) {
      pinBtn.addEventListener("click", function (e) {
        e.stopPropagation();
        const pinned = card.classList.toggle("kg-pinned");
        pinBtn.textContent = pinned ? "Unpin" : "Pin";
      });
    }
  });
</script>
"""


# ---------------------------------------------------------------------------
# 1. IMDb Scraping and JSON-LD Extraction
# ---------------------------------------------------------------------------

def get_imdb_id_from_url(url: str) -> str:
    """Extract the IMDb identifier (e.g., 'tt0110912') from a full URL."""
    return url.split("?")[0].rstrip("/").split("/")[-1]


async def fetch_imdb_pages(urls: list[str], offline_mode: bool = False) -> dict[str, str]:
    """Load IMDb HTML pages from cache or fetch missing/incomplete pages via Playwright."""
    CACHE_DIR.mkdir(exist_ok=True)
    results: dict[str, str] = {}
    urls_to_fetch: list[tuple[str, str, Path]] = []

    for url in urls:
        imdb_id = get_imdb_id_from_url(url)
        cache_file = CACHE_DIR / f"{imdb_id}.html"

        if cache_file.exists():
            cached_html = cache_file.read_text(encoding="utf-8")
            if "<h1" in cached_html:
                print(f"IMDb cache hit: {imdb_id}")
                results[imdb_id] = cached_html
                continue
            print(f"IMDb cache incomplete for {imdb_id}, refetching.")

        urls_to_fetch.append((imdb_id, url, cache_file))

    if not urls_to_fetch:
        return results

    if offline_mode:
        missing = [iid for iid, _, _ in urls_to_fetch]
        raise FileNotFoundError(f"Offline mode enabled and IMDb cache is missing: {missing}")

    async with async_playwright() as p:
        launch_kwargs = {
            "user_data_dir": str(PROFILE_DIR),
            "headless": False,
            "locale": "en-US",
            "viewport": {"width": 1280, "height": 800},
            "args": ["--disable-blink-features=AutomationControlled"],
        }
        try:
            context = await p.chromium.launch_persistent_context(channel="chrome", **launch_kwargs)
        except Exception:
            context = await p.chromium.launch_persistent_context(**launch_kwargs)
        page = context.pages[0] if context.pages else await context.new_page()

        for imdb_id, url, cache_file in urls_to_fetch:
            print(f"Fetching IMDb page: {imdb_id} ({url})")
            await page.goto(url, wait_until="domcontentloaded", timeout=30000)
            await page.wait_for_selector('script[type="application/ld+json"]', state="attached", timeout=60000)
            await page.wait_for_selector("h1", state="visible", timeout=30000)

            html_text = await page.content()
            cache_file.write_text(html_text, encoding="utf-8")
            results[imdb_id] = html_text
            print(f"Saved IMDb cache: {cache_file}")
            await asyncio.sleep(2)

        await context.close()

    return results


def extract_movie_data(html_text: str, imdb_id: str) -> dict:
    """Parse structured movie metadata from the JSON-LD block of an IMDb page."""
    soup = BeautifulSoup(html_text, "html.parser")
    tag = soup.find("script", attrs={"type": "application/ld+json"})
    if tag is None:
        raise ValueError(f"Missing JSON-LD block in HTML for {imdb_id}")

    raw_data = json.loads(tag.get_text(strip=True))
    entity = raw_data.get("mainEntity") if isinstance(raw_data.get("mainEntity"), dict) else raw_data

    raw_url = entity.get("url", f"/title/{imdb_id}/")
    full_url = f"https://www.imdb.com{raw_url}" if raw_url.startswith("/") else raw_url

    raw_directors = entity.get("director", [])
    if isinstance(raw_directors, dict):
        raw_directors = [raw_directors]

    directors = []
    for d in raw_directors:
        if isinstance(d, dict) and d.get("name"):
            d_url = d.get("url", "")
            if d_url.startswith("/"):
                d_url = f"https://www.imdb.com{d_url}"
            directors.append({"name": unescape(d["name"]), "url": d_url})

    genres = entity.get("genre", [])
    if isinstance(genres, str):
        genres = [genres]

    rating_obj = entity.get("aggregateRating") or {}
    description = unescape(entity.get("description", "")) if entity.get("description") else ""

    return {
        "imdb_id": imdb_id,
        "type": entity.get("@type", "Movie"),
        "name": unescape(entity.get("name", "")),
        "url": full_url,
        "date_published": entity.get("datePublished"),
        "directors": directors,
        "genres": genres,
        "imdb_rating": rating_obj.get("ratingValue"),
        "imdb_votes": rating_obj.get("ratingCount"),
        "description": description,
        "image": entity.get("image"),
    }


# ---------------------------------------------------------------------------
# 2. Wikidata SPARQL Preloader
# ---------------------------------------------------------------------------

def _empty_wikidata_movie(imdb_id: str, error: str | None = None) -> dict:
    return {
        "imdb_id": imdb_id,
        "found": False,
        "error": error,
        "wikidata_uri": None,
        "directors": [],
        "release_date": None,
        "awards": [],
        "budget": None,
        "box_office": None,
        "wikipedia_url": None,
    }


def _safe_float(value: str | None) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def preload_wikidata_movies(
    imdb_ids: list[str],
    offline_mode: bool = False,
    timeout: int = 30,
    retry_on_429: bool = True,
) -> dict[str, dict]:
    """Load movie metadata from Wikidata cache or fetch missing IDs in a single batch SPARQL query."""
    WIKIDATA_CACHE_DIR.mkdir(parents=True, exist_ok=True)
    results: dict[str, dict] = {}
    missing_ids: list[str] = []

    for imdb_id in dict.fromkeys(imdb_ids):
        cache_file = WIKIDATA_CACHE_DIR / f"{imdb_id}.json"
        if cache_file.exists():
            print(f"Wikidata cache hit: {imdb_id}")
            results[imdb_id] = json.loads(cache_file.read_text(encoding="utf-8"))
        else:
            missing_ids.append(imdb_id)

    if not missing_ids:
        return results

    if offline_mode:
        print(f"Wikidata offline mode, skipping: {missing_ids}")
        for imdb_id in missing_ids:
            results[imdb_id] = _empty_wikidata_movie(imdb_id, error="offline_mode")
        return results

    values_clause = " ".join(f'"{iid}"' for iid in missing_ids)
    query = SPARQL_MOVIES_TEMPLATE.replace("__IMDB_VALUES__", values_clause)
    print(f"Querying Wikidata for {len(missing_ids)} movies: {missing_ids}")

    sparql = SPARQLWrapper(WIKIDATA_ENDPOINT, agent=WIKIDATA_USER_AGENT)
    sparql.setQuery(query)
    sparql.setReturnFormat(JSON)
    sparql.setTimeout(timeout)

    bindings = None
    attempts = 2 if retry_on_429 else 1
    for attempt in range(attempts):
        try:
            bindings = sparql.query().convert()["results"]["bindings"]
            break
        except Exception as exc:
            if "429" in str(exc) and attempt == 0 and retry_on_429:
                print("Wikidata rate limit (429) hit. Waiting 65 seconds before retrying.")
                time.sleep(65)
                continue
            print(f"Wikidata query error: {exc}")
            for imdb_id in missing_ids:
                results[imdb_id] = _empty_wikidata_movie(imdb_id, error=str(exc))
            return results

    grouped_rows: dict[str, list[dict]] = {iid: [] for iid in missing_ids}
    for row in bindings or []:
        iid = row["imdbId"]["value"]
        if iid in grouped_rows:
            grouped_rows[iid].append(row)

    def get_val(row: dict, key: str) -> str | None:
        return row[key]["value"] if key in row else None

    for imdb_id, rows in grouped_rows.items():
        cache_file = WIKIDATA_CACHE_DIR / f"{imdb_id}.json"

        if not rows:
            record = _empty_wikidata_movie(imdb_id)
        else:
            directors_map: dict[str, str] = {}
            release_dates: list[str] = []
            awards_set: set[str] = set()
            budget = None
            box_office = None
            wikipedia_url = None

            for row in rows:
                d_uri = get_val(row, "director")
                d_name = get_val(row, "directorLabel")
                if d_uri and d_name:
                    directors_map[d_uri] = d_name

                raw_date = get_val(row, "pubDate")
                if raw_date:
                    release_dates.append(raw_date.split("T")[0])

                award_name = get_val(row, "awardLabel")
                if award_name:
                    awards_set.add(award_name)

                if budget is None:
                    budget = _safe_float(get_val(row, "budget"))
                if box_office is None:
                    box_office = _safe_float(get_val(row, "boxOffice"))
                if wikipedia_url is None:
                    wikipedia_url = get_val(row, "wikipediaUrl")

            record = {
                "imdb_id": imdb_id,
                "found": True,
                "error": None,
                "wikidata_uri": get_val(rows[0], "item"),
                "directors": [{"uri": uri, "name": name} for uri, name in directors_map.items()],
                "release_date": min(release_dates) if release_dates else None,
                "awards": sorted(awards_set),
                "budget": budget,
                "box_office": box_office,
                "wikipedia_url": wikipedia_url,
            }

        cache_file.write_text(json.dumps(record, indent=2, ensure_ascii=False), encoding="utf-8")
        print(f"Saved Wikidata cache: {cache_file}")
        results[imdb_id] = record

    return results


# ---------------------------------------------------------------------------
# 3. MovieLens Local RDF Engine and Similarity Queries
# ---------------------------------------------------------------------------

def ensure_movielens_dataset() -> Path:
    """Download and extract the MovieLens ml-latest-small dataset if not cached."""
    MOVIELENS_DIR.mkdir(parents=True, exist_ok=True)
    extracted_dir = MOVIELENS_DIR / "ml-latest-small"

    if not extracted_dir.exists():
        print("Downloading MovieLens ml-latest-small.zip...")
        contexts = [
            ssl.create_default_context(cafile=certifi.where()),
            ssl._create_unverified_context(),
        ]
        for ctx in contexts:
            try:
                with urllib.request.urlopen(MOVIELENS_URL, context=ctx, timeout=30) as resp, MOVIELENS_ZIP.open("wb") as out_f:
                    shutil.copyfileobj(resp, out_f)
                break
            except ssl.SSLError:
                continue
        else:
            raise RuntimeError("Failed to download MovieLens dataset due to SSL verification errors.")

        with zipfile.ZipFile(MOVIELENS_ZIP, "r") as zf:
            zf.extractall(MOVIELENS_DIR)
        print(f"Extracted MovieLens dataset to {extracted_dir}")
    else:
        print(f"MovieLens cache hit: {extracted_dir}")

    return extracted_dir


def build_movielens_engine() -> dict:
    """Load MovieLens CSV files into an in-memory RDF graph and centered user-rating index."""
    data_dir = ensure_movielens_dataset()

    imdb_to_ml: dict[int, int] = {}
    ml_to_imdb: dict[int, str] = {}
    with (data_dir / "links.csv").open(encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row["imdbId"]:
                imdb_num = int(row["imdbId"])
                ml_id = int(row["movieId"])
                imdb_to_ml[imdb_num] = ml_id
                ml_to_imdb[ml_id] = f"tt{imdb_num:07d}"

    ml_movies: dict[int, dict] = {}
    with (data_dir / "movies.csv").open(encoding="utf-8") as f:
        for row in csv.DictReader(f):
            ml_id = int(row["movieId"])
            genres = [] if row["genres"] == "(no genres listed)" else row["genres"].split("|")
            ml_movies[ml_id] = {"title": row["title"], "genres": genres}

    movie_ratings: dict[int, list[float]] = defaultdict(list)
    user_ratings: dict[int, dict[int, float]] = defaultdict(dict)
    with (data_dir / "ratings.csv").open(encoding="utf-8") as f:
        for row in csv.DictReader(f):
            u_id = int(row["userId"])
            m_id = int(row["movieId"])
            rating = float(row["rating"])
            movie_ratings[m_id].append(rating)
            user_ratings[u_id][m_id] = rating

    user_means = {u_id: sum(r_map.values()) / len(r_map) for u_id, r_map in user_ratings.items()}
    centered_by_movie: dict[int, dict[int, float]] = defaultdict(dict)
    for u_id, r_map in user_ratings.items():
        u_mean = user_means[u_id]
        for m_id, rating in r_map.items():
            centered_by_movie[m_id][u_id] = rating - u_mean

    movie_tags_counter: dict[int, Counter] = defaultdict(Counter)
    with (data_dir / "tags.csv").open(encoding="utf-8") as f:
        for row in csv.DictReader(f):
            m_id = int(row["movieId"])
            clean_tag = row["tag"].strip().lower()
            if clean_tag:
                movie_tags_counter[m_id][clean_tag] += 1

    ml_graph = Graph()
    ml_graph.bind("kg", KG)
    ml_graph.bind("schema", SCHEMA)

    for ml_id, imdb_str in ml_to_imdb.items():
        ratings_list = movie_ratings.get(ml_id, [])
        if not ratings_list:
            continue

        movie_uri = URIRef(f"https://www.imdb.com/title/{imdb_str}/")
        count = len(ratings_list)
        mean_val = sum(ratings_list) / count
        variance = sum((r - mean_val) ** 2 for r in ratings_list) / count
        std_dev = math.sqrt(variance)

        ml_graph.add((movie_uri, RDF.type, SCHEMA.Movie))
        ml_graph.add((movie_uri, KG.mlRating, Literal(round(mean_val, 2), datatype=XSD.decimal)))
        ml_graph.add((movie_uri, KG.mlRatingCount, Literal(count, datatype=XSD.integer)))
        ml_graph.add((movie_uri, KG.mlStdDev, Literal(round(std_dev, 2), datatype=XSD.decimal)))

        for tag_text, _ in movie_tags_counter[ml_id].most_common(8):
            ml_graph.add((movie_uri, KG.hasTheme, Literal(tag_text, lang="en")))

    print(f"MovieLens RDF graph built with {len(ml_graph)} triples.")
    return {
        "graph": ml_graph,
        "imdb_to_ml": imdb_to_ml,
        "ml_to_imdb": ml_to_imdb,
        "ml_movies": ml_movies,
        "centered_by_movie": centered_by_movie,
        "movie_tags": movie_tags_counter,
    }


def query_movielens_for_movie(
    ml_engine: dict,
    imdb_id: str,
    imdb_rating: float | None = None,
    top_n: int = 5,
    min_common_users: int = 15,
) -> dict:
    """Query local MovieLens RDF graph via SPARQL and compute Top N similar movies via adjusted cosine similarity."""
    imdb_num = int(imdb_id.replace("tt", ""))
    ml_id = ml_engine["imdb_to_ml"].get(imdb_num)
    if ml_id is None:
        return {"found": False, "imdb_id": imdb_id}

    movie_uri = f"https://www.imdb.com/title/{imdb_id}/"
    sparql_query = f"""
    PREFIX kg: <https://example.org/kg/ontology#>
    SELECT ?rating ?count ?stdDev ?theme WHERE {{
      <{movie_uri}> kg:mlRating ?rating ;
                    kg:mlRatingCount ?count ;
                    kg:mlStdDev ?stdDev .
      OPTIONAL {{ <{movie_uri}> kg:hasTheme ?theme . }}
    }}
    """
    rows = list(ml_engine["graph"].query(sparql_query))
    if not rows:
        return {"found": False, "imdb_id": imdb_id}

    ml_rating_5 = float(rows[0]["rating"])
    ml_rating_10 = round(ml_rating_5 * 2, 2)
    ml_count = int(rows[0]["count"])
    ml_std = float(rows[0]["stdDev"])
    themes = list(dict.fromkeys(str(r["theme"]) for r in rows if r["theme"]))

    if ml_std >= 1.05:
        polarization_label = "High polarization (divisive among viewers)"
    elif ml_std >= 0.85:
        polarization_label = "Moderate polarization"
    else:
        polarization_label = "Low polarization (strong consensus)"

    rating_delta = round(ml_rating_10 - float(imdb_rating), 2) if imdb_rating is not None else None

    target_users = ml_engine["centered_by_movie"].get(ml_id, {})
    target_norm = math.sqrt(sum(v * v for v in target_users.values()))

    similarities = []
    if target_norm > 0:
        for other_ml_id, other_users in ml_engine["centered_by_movie"].items():
            if other_ml_id == ml_id or other_ml_id not in ml_engine["ml_to_imdb"]:
                continue

            common_users = target_users.keys() & other_users.keys()
            if len(common_users) < min_common_users:
                continue

            dot_product = sum(target_users[u] * other_users[u] for u in common_users)
            other_norm = math.sqrt(sum(v * v for v in other_users.values()))
            if other_norm == 0:
                continue

            cos_sim = dot_product / (target_norm * other_norm)
            if cos_sim > 0:
                similarities.append((cos_sim, len(common_users), other_ml_id))

    similarities.sort(reverse=True)

    target_tags_set = set(ml_engine["movie_tags"][ml_id].keys())
    target_genres_set = set(ml_engine["ml_movies"][ml_id]["genres"])

    similar_movies = []
    for sim_score, common_cnt, other_ml_id in similarities[:top_n]:
        other_imdb_id = ml_engine["ml_to_imdb"][other_ml_id]
        other_info = ml_engine["ml_movies"][other_ml_id]
        other_tags_set = set(ml_engine["movie_tags"][other_ml_id].keys())

        similar_movies.append({
            "imdb_id": other_imdb_id,
            "url": f"https://www.imdb.com/title/{other_imdb_id}/",
            "title": other_info["title"],
            "similarity": round(sim_score, 3),
            "common_raters": common_cnt,
            "shared_tags": sorted(target_tags_set & other_tags_set)[:3],
            "shared_genres": sorted(target_genres_set & set(other_info["genres"]))[:3],
        })

    return {
        "found": True,
        "imdb_id": imdb_id,
        "ml_movie_id": ml_id,
        "ml_rating_5": ml_rating_5,
        "ml_rating_10": ml_rating_10,
        "ml_count": ml_count,
        "ml_std": ml_std,
        "polarization": polarization_label,
        "rating_delta": rating_delta,
        "themes": themes,
        "similar_movies": similar_movies,
    }


# ---------------------------------------------------------------------------
# 4. Schema.org Microdata Injection and RDF Extraction
# ---------------------------------------------------------------------------

def _format_money(val: float | None) -> str:
    return "N/A" if val is None else f"${val:,.0f}"


def inject_movie_microdata_and_tooltip(
    html_text: str,
    movie: dict,
    wd: dict,
    ml: dict,
    wd_lookup: dict[str, dict],
) -> str:
    """Inject Schema.org Microdata (Movie + Product multi-type) and an enrichment card into an IMDb HTML page."""
    soup = BeautifulSoup(html_text, "html.parser")

    if soup.head and soup.head.find("base") is None:
        soup.head.insert(0, soup.new_tag("base", href="https://www.imdb.com/"))
    if soup.head:
        soup.head.append(BeautifulSoup(KG_TOOLTIP_CSS, "html.parser"))

    h1_tag = soup.find("h1")
    container = soup.find("main")
    if container is None or (h1_tag is not None and container not in h1_tag.parents):
        container = soup.body
    if container is None:
        raise ValueError("Missing <main> or <body> element in HTML.")

    container["itemscope"] = ""
    container["itemtype"] = "https://schema.org/Movie https://schema.org/Product"
    container["itemid"] = movie["url"]

    name_target = None
    if h1_tag is not None:
        for span in h1_tag.find_all("span"):
            if span.get_text(strip=True) == movie["name"]:
                name_target = span
                break
        if name_target is None and h1_tag.get_text(strip=True) == movie["name"]:
            name_target = h1_tag
    if name_target is not None:
        name_target["itemprop"] = "name"

    base_meta_div = soup.new_tag("div", attrs={"id": "kg-base-movie-microdata", "style": "display:none;"})
    if name_target is None:
        base_meta_div.append(soup.new_tag("meta", attrs={"itemprop": "name", "content": movie["name"]}))
    base_meta_div.append(soup.new_tag("link", attrs={"itemprop": "url", "href": movie["url"]}))
    if movie.get("image"):
        base_meta_div.append(soup.new_tag("link", attrs={"itemprop": "image", "href": movie["image"]}))
    if movie.get("description"):
        base_meta_div.append(soup.new_tag("meta", attrs={"itemprop": "description", "content": movie["description"]}))
    for genre in movie.get("genres", []):
        base_meta_div.append(soup.new_tag("meta", attrs={"itemprop": "genre", "content": genre}))
    container.insert(0, base_meta_div)

    esc = html_lib.escape

    directors_source = wd.get("directors") or movie.get("directors") or []
    directors_html_parts = []
    for d in directors_source:
        d_uri = d.get("uri") or d.get("url") or ""
        d_name = esc(d.get("name", ""))
        item_id_attr = f' itemid="{esc(d_uri)}"' if d_uri else ""
        if d_uri:
            directors_html_parts.append(
                f'<span itemprop="director" itemscope itemtype="https://schema.org/Person"{item_id_attr}>'
                f'<a href="{esc(d_uri)}" target="_blank" class="kg-ext-link" itemprop="url">'
                f'<span itemprop="name">{d_name}</span></a></span>'
            )
        else:
            directors_html_parts.append(
                f'<span itemprop="director" itemscope itemtype="https://schema.org/Person">'
                f'<span itemprop="name">{d_name}</span></span>'
            )
    directors_block = ", ".join(directors_html_parts) if directors_html_parts else "N/A"

    release_date = movie.get("date_published") or wd.get("release_date") or ""
    date_html = (
        f'<time itemprop="datePublished" datetime="{esc(release_date)}">{esc(release_date)}</time>'
        if release_date
        else "N/A"
    )

    budget_str = _format_money(wd.get("budget"))
    box_office_str = _format_money(wd.get("box_office"))

    same_as_links = []
    if wd.get("wikidata_uri"):
        wd_uri = esc(wd["wikidata_uri"])
        same_as_links.append(
            f'<a itemprop="sameAs" href="{wd_uri}" target="_blank" class="kg-ext-link">Wikidata ({wd_uri.split("/")[-1]})</a>'
        )
    if wd.get("wikipedia_url"):
        wp_uri = esc(wd["wikipedia_url"])
        same_as_links.append(
            f'<a itemprop="sameAs" href="{wp_uri}" target="_blank" class="kg-ext-link">Wikipedia</a>'
        )

    awards = wd.get("awards", [])
    awards_html = ""
    if awards:
        items = []
        for idx, aw in enumerate(awards):
            hidden_style = ' style="display:none;"' if idx >= 4 else ""
            items.append(f'<li itemprop="award"{hidden_style}>{esc(aw)}</li>')
        extra_note = f"<li><em>...and {len(awards) - 4} more in the RDF graph</em></li>" if len(awards) > 4 else ""
        awards_html = (
            f'<div class="kg-section"><div class="kg-section-label">Awards (Wikidata: {len(awards)})</div>'
            f'<ul class="kg-awards-list">{"".join(items)}{extra_note}</ul></div>'
        )

    ml_section_html = ""
    if ml.get("found"):
        delta_str = f"{ml['rating_delta']:+.2f} vs IMDb" if ml.get("rating_delta") is not None else "no IMDb comparison"
        pills_html = "".join(
            f'<span class="kg-pill" itemprop="keywords">{esc(t)}</span>' for t in ml.get("themes", [])
        ) or '<span style="color:#9ca3af;">no tags</span>'

        sim_items_html = []
        for sim in ml.get("similar_movies", []):
            sim_wd = wd_lookup.get(sim["imdb_id"], {})
            sim_dirs = ", ".join(d["name"] for d in sim_wd.get("directors", []))
            dir_badge = f" | dir. {esc(sim_dirs)}" if sim_dirs else ""
            if sim["shared_tags"]:
                reason = f"shared themes: {', '.join(esc(t) for t in sim['shared_tags'])}"
            elif sim["shared_genres"]:
                reason = f"genres: {', '.join(esc(g) for g in sim['shared_genres'])}"
            else:
                reason = f"rating overlap ({sim['common_raters']} common raters)"

            sim_dir_microdata = "".join(
                f'<span itemprop="director" itemscope itemtype="https://schema.org/Person" '
                f'itemid="{esc(d["uri"])}" style="display:none;"><meta itemprop="name" content="{esc(d["name"])}"/></span>'
                for d in sim_wd.get("directors", [])
            )

            sim_items_html.append(
                f'<li class="kg-sim-item" itemprop="isSimilarTo" itemscope itemtype="https://schema.org/Movie" itemid="{esc(sim["url"])}">'
                f'  <div class="kg-sim-top">'
                f'    <a href="{esc(sim["url"])}" target="_blank" class="kg-sim-link" itemprop="url">'
                f'      <span itemprop="name">{esc(sim["title"])}</span>'
                f'    </a>'
                f'    <span class="kg-sim-score">sim: {sim["similarity"]:.3f}</span>'
                f'  </div>'
                f'  <div class="kg-sim-meta">{reason}{dir_badge}</div>'
                f'  {sim_dir_microdata}'
                f'</li>'
            )

        ml_section_html = f"""
        <div class="kg-section">
          <div class="kg-section-label">Community Reception &amp; Polarization (MovieLens RDF)</div>
          <div class="kg-grid">
            <div class="kg-kv" itemprop="aggregateRating" itemscope itemtype="https://schema.org/AggregateRating">
              <meta itemprop="name" content="MovieLens Community"/>
              <meta itemprop="bestRating" content="5"/>
              <span class="kg-k">MovieLens Rating ({esc(delta_str)})</span>
              <span class="kg-v"><span itemprop="ratingValue">{ml['ml_rating_5']}</span>/5 ({ml['ml_rating_10']}/10, <span itemprop="ratingCount">{ml['ml_count']}</span> votes)</span>
            </div>
            <div class="kg-kv" itemprop="additionalProperty" itemscope itemtype="https://schema.org/PropertyValue">
              <meta itemprop="name" content="MovieLens Rating Polarization (StdDev)"/>
              <span class="kg-k">Rating Polarization (std = <span itemprop="value">{ml['ml_std']}</span>)</span>
              <span class="kg-v">{esc(ml['polarization'])}</span>
            </div>
          </div>
        </div>

        <div class="kg-section">
          <div class="kg-section-label">Community Themes (MovieLens Tags)</div>
          <div class="kg-pills">{pills_html}</div>
        </div>

        <div class="kg-section">
          <div class="kg-section-label">Top 5 Similar Movies (Collaborative Filtering)</div>
          <ul class="kg-sim-list">{"".join(sim_items_html)}</ul>
        </div>
        """

    tooltip_html = f"""
    <div class="kg-hover-anchor" id="kg-hover-wrapper">
      <span class="kg-title-badge" tabindex="0" title="Hover or click to view Wikidata and MovieLens data">
        Knowledge Graph
      </span>
      <div class="kg-tooltip-card" id="kg-tooltip-card">
        <div class="kg-card-header">
          <span class="kg-card-title">Semantic Enrichment: {esc(movie['name'])}</span>
          <button type="button" class="kg-pin-btn" id="kg-pin-toggle">Pin</button>
        </div>

        <div class="kg-section">
          <div class="kg-section-label">Metadata &amp; Financials (IMDb + Wikidata SPARQL)</div>
          <div class="kg-grid">
            <div class="kg-kv">
              <span class="kg-k">Director</span>
              <span class="kg-v">{directors_block}</span>
            </div>
            <div class="kg-kv">
              <span class="kg-k">Release Date</span>
              <span class="kg-v">{date_html}</span>
            </div>
            <div class="kg-kv" itemprop="additionalProperty" itemscope itemtype="https://schema.org/PropertyValue">
              <meta itemprop="name" content="Budget (USD)"/>
              <span class="kg-k">Budget</span>
              <span class="kg-v" itemprop="value">{esc(budget_str)}</span>
            </div>
            <div class="kg-kv" itemprop="additionalProperty" itemscope itemtype="https://schema.org/PropertyValue">
              <meta itemprop="name" content="Box Office (USD)"/>
              <span class="kg-k">Box Office</span>
              <span class="kg-v" itemprop="value">{esc(box_office_str)}</span>
            </div>
          </div>
          <div class="kg-links">{"".join(same_as_links)}</div>
        </div>

        {awards_html}
        {ml_section_html}
      </div>
    </div>
    """

    tooltip_fragment = BeautifulSoup(tooltip_html, "html.parser")
    if h1_tag is not None:
        h1_tag.insert_after(tooltip_fragment)
    else:
        container.insert(1, tooltip_fragment)

    if soup.body:
        soup.body.append(BeautifulSoup(KG_TOOLTIP_JS, "html.parser"))

    return str(soup)


def _add_microdata_item(item: dict, graph: Graph) -> URIRef | BNode:
    """Recursively convert an extruct Microdata item into RDF triples."""
    raw_id = item.get("id")
    subject = URIRef(raw_id) if raw_id else BNode()

    raw_types = item.get("type", [])
    if isinstance(raw_types, str):
        type_tokens = raw_types.split()
    else:
        type_tokens = [tok for t in raw_types for tok in str(t).split()]
    for t in type_tokens:
        graph.add((subject, RDF.type, URIRef(t)))

    for prop, values in item.get("properties", {}).items():
        pred = URIRef(prop) if prop.startswith(("http://", "https://")) else SCHEMA[prop]
        if not isinstance(values, list):
            values = [values]

        for val in values:
            if isinstance(val, dict):
                child_node = _add_microdata_item(val, graph)
                graph.add((subject, pred, child_node))
            elif isinstance(val, str):
                clean = " ".join(val.split())
                if not clean:
                    continue
                if prop in URL_PROPS and clean.startswith(("http://", "https://")):
                    graph.add((subject, pred, URIRef(clean)))
                else:
                    graph.add((subject, pred, Literal(clean)))

    return subject


def extract_rdf_from_annotated_pages(movies: list[dict], merged_ttl_path: Path) -> Graph:
    """Extract Microdata from each annotated HTML page into per-movie and merged Turtle graphs."""
    RDF_DIR.mkdir(parents=True, exist_ok=True)
    extracted_graph = Graph()
    extracted_graph.bind("schema", SCHEMA)

    for m in movies:
        iid = m["imdb_id"]
        html_file = ANNOTATED_DIR / f"annotated_{iid}.html"
        html_text = html_file.read_text(encoding="utf-8")

        extracted = extruct.extract(
            html_text,
            base_url=m["url"],
            syntaxes=["microdata"],
            uniform=False,
        )
        md_items = extracted.get("microdata", [])

        single_graph = Graph()
        single_graph.bind("schema", SCHEMA)
        for item in md_items:
            _add_microdata_item(item, single_graph)
            _add_microdata_item(item, extracted_graph)

        ttl_path = RDF_DIR / f"graph_{iid}.ttl"
        single_graph.serialize(destination=str(ttl_path), format="turtle")
        print(f"Extracted {html_file.name}: {len(md_items)} root item(s), {len(single_graph)} triples -> rdf/{ttl_path.name}")

    extracted_graph.serialize(destination=str(merged_ttl_path), format="turtle")
    print(f"Saved merged knowledge graph: {merged_ttl_path} ({len(extracted_graph)} unique triples)")
    return extracted_graph


# ---------------------------------------------------------------------------
# 5. Validation and SPARQL Analytical Use Cases
# ---------------------------------------------------------------------------

def validate_knowledge_graph(ttl_path: Path) -> dict:
    """Audit the extracted RDF graph for Schema.org completeness, URI validity, and label quality."""
    g = Graph()
    g.parse(str(ttl_path), format="turtle")

    issues = []
    warnings = []

    main_movies = sorted(set(g.subjects(SCHEMA.aggregateRating, None)), key=str)
    all_movies = sorted(set(g.subjects(RDF.type, SCHEMA.Movie)), key=str)
    persons = sorted(set(g.subjects(RDF.type, SCHEMA.Person)), key=str)

    expected_props = [
        ("name", SCHEMA.name),
        ("url", SCHEMA.url),
        ("datePublished", SCHEMA.datePublished),
        ("director", SCHEMA.director),
        ("sameAs", SCHEMA.sameAs),
        ("aggregateRating", SCHEMA.aggregateRating),
        ("isSimilarTo", SCHEMA.isSimilarTo),
    ]

    for m_uri in main_movies:
        m_name = str(next(g.objects(m_uri, SCHEMA.name), m_uri))
        if (m_uri, RDF.type, SCHEMA.Product) not in g:
            warnings.append(f"[{m_name}] Missing schema:Product multi-type alongside schema:Movie")

        for label, pred in expected_props:
            if not any(g.objects(m_uri, pred)):
                issues.append(f"[{m_name}] Missing property schema:{label}")

        sim_count = len(list(g.objects(m_uri, SCHEMA.isSimilarTo)))
        if sim_count < 5:
            warnings.append(f"[{m_name}] Fewer than 5 recommendations found ({sim_count})")

        for agg in g.objects(m_uri, SCHEMA.aggregateRating):
            if next(g.objects(agg, SCHEMA.ratingValue), None) is None or next(g.objects(agg, SCHEMA.ratingCount), None) is None:
                issues.append(f"[{m_name}] Incomplete AggregateRating (missing ratingValue or ratingCount)")

        for prop_node in g.objects(m_uri, SCHEMA.additionalProperty):
            if next(g.objects(prop_node, SCHEMA.name), None) is None or next(g.objects(prop_node, SCHEMA.value), None) is None:
                issues.append(f"[{m_name}] Incomplete PropertyValue node")

    for s, p, o in g:
        if isinstance(o, Literal):
            text = str(o).strip()
            if not text:
                issues.append(f"Empty literal at ({s}, {p})")
            if p in (SCHEMA.name, SCHEMA.award) and re.fullmatch(r"Q\d+", text):
                issues.append(f"Unresolved Wikidata ID '{text}' at {s} ({p})")
        elif isinstance(o, URIRef):
            uri_str = str(o)
            if not uri_str.startswith(("http://", "https://")) or " " in uri_str:
                issues.append(f"Invalid or relative URI: {uri_str}")

    for p_uri in persons:
        names = [str(n) for n in g.objects(p_uri, SCHEMA.name)]
        if not names:
            issues.append(f"Person node missing schema:name: {p_uri}")
        elif any(n.startswith(("http://", "https://")) for n in names):
            issues.append(f"URL stored in schema:name instead of text: {p_uri} -> {names}")

    print(f"\nValidation report: {ttl_path.name}")
    print(f"  Triples: {len(g)} | Main movies: {len(main_movies)} | All movies: {len(all_movies)} | Persons: {len(persons)}")
    print(f"  Errors: {len(issues)} | Warnings: {len(warnings)}")
    for item in issues:
        print(f"  ERROR: {item}")
    for item in warnings:
        print(f"  WARNING: {item}")
    if not issues and not warnings:
        print("  Status: PASSED")

    return {"triples": len(g), "issues": issues, "warnings": warnings}


def run_sparql_use_cases(ttl_path: Path) -> None:
    """Run three analytical SPARQL queries against the exported Turtle graph."""
    kg = Graph()
    kg.parse(str(ttl_path), format="turtle")
    print(f"\nLoaded {ttl_path.name} ({len(kg)} triples).")

    q1 = """
    PREFIX schema: <https://schema.org/>

    SELECT ?recMovie (MIN(?recName) AS ?title)
           (COUNT(DISTINCT ?src) AS ?recommendedByCount)
           (GROUP_CONCAT(DISTINCT ?dirName; SEPARATOR=", ") AS ?directors)
    WHERE {
      ?src a schema:Movie ;
           schema:isSimilarTo ?recMovie .
      ?recMovie schema:name ?recName .
      OPTIONAL {
        ?recMovie schema:director ?dir .
        ?dir schema:name ?dirName .
      }
    }
    GROUP BY ?recMovie
    ORDER BY DESC(?recommendedByCount) ?title
    LIMIT 10
    """
    print("\nUse Case 1: Most frequently recommended movies and their directors")
    for row in kg.query(q1):
        print(f"  {row['title']} | recommended by {row['recommendedByCount']} movie(s) | dir. {row['directors'] or 'N/A'}")

    q2 = """
    PREFIX schema: <https://schema.org/>
    PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>

    SELECT ?movie (MIN(?name) AS ?title)
           (SAMPLE(?mlRating) AS ?ratingML)
           (SAMPLE(?stdVal) AS ?polarizationStd)
           (COUNT(DISTINCT ?award) AS ?awardsCount)
    WHERE {
      ?movie a schema:Movie ;
             schema:name ?name ;
             schema:aggregateRating ?agg ;
             schema:additionalProperty ?prop .
      ?agg schema:ratingValue ?mlRating .
      ?prop schema:name "MovieLens Rating Polarization (StdDev)" ;
            schema:value ?stdVal .
      OPTIONAL { ?movie schema:award ?award . }
    }
    GROUP BY ?movie
    ORDER BY DESC(MAX(xsd:decimal(?stdVal)))
    """
    print("\nUse Case 2: Main movies ranked by rating polarization vs Wikidata awards")
    for row in kg.query(q2):
        print(
            f"  {row['title']:22s} | ML: {row['ratingML']}/5 | "
            f"std={row['polarizationStd']} | awards: {row['awardsCount']}"
        )

    q3 = """
    PREFIX schema: <https://schema.org/>

    SELECT (MIN(?n1) AS ?fromMovie) (MIN(?n2) AS ?toMovie) (SAMPLE(?mutual) AS ?isMutual)
    WHERE {
      ?m1 a schema:Movie ;
          schema:aggregateRating ?a1 ;
          schema:name ?n1 ;
          schema:isSimilarTo ?m2 .
      ?m2 a schema:Movie ;
          schema:aggregateRating ?a2 ;
          schema:name ?n2 .
      OPTIONAL {
        ?m2 schema:isSimilarTo ?m1 .
        BIND("YES (mutual)" AS ?back)
      }
      BIND(COALESCE(?back, "NO (one-way)") AS ?mutual)
    }
    GROUP BY ?m1 ?m2
    """
    print("\nUse Case 3: Direct similarity links between main movies (asymmetry check)")
    rows_q3 = list(kg.query(q3))
    if rows_q3:
        for row in rows_q3:
            print(f"  {row['fromMovie']} -> {row['toMovie']} | mutual: {row['isMutual']}")
    else:
        print("  No direct links found among the selected main movies.")


# ---------------------------------------------------------------------------
# 6. Visualization (PyVis) and Standalone HTML Portal
# ---------------------------------------------------------------------------

def _label_from_graph(g: Graph, uri) -> str:
    names = [str(n).strip() for n in g.objects(uri, SCHEMA.name) if str(n).strip()]
    return min(names, key=len) if names else str(uri).rstrip("/").split("/")[-1]


def get_poster_data_uri(img_url: str, imdb_id: str, size: int = 200) -> str | None:
    """Download and crop a movie poster to a square thumbnail in cache, returning a base64 data URI."""
    POSTERS_DIR.mkdir(parents=True, exist_ok=True)
    poster_file = POSTERS_DIR / f"{imdb_id}.jpg"

    if not poster_file.exists():
        req = urllib.request.Request(img_url, headers={"User-Agent": "Mozilla/5.0"})
        ctx = ssl._create_unverified_context()
        try:
            with urllib.request.urlopen(req, context=ctx, timeout=15) as resp:
                raw_bytes = resp.read()
            img = Image.open(BytesIO(raw_bytes)).convert("RGB")
            square = ImageOps.fit(img, (size, size), method=Image.Resampling.LANCZOS, centering=(0.5, 0.2))
            square.save(poster_file, format="JPEG", quality=85)
        except Exception as exc:
            print(f"Poster download skipped for {imdb_id}: {exc}")
            return None

    b64 = base64.b64encode(poster_file.read_bytes()).decode("ascii")
    return f"data:image/jpeg;base64,{b64}"


def build_graph_visualization(ttl_path: Path, output_path: Path, portal_filename: str | None = None) -> Path:
    """Generate a standalone PyVis HTML graph with layer filters directly from the extracted Turtle file."""
    g = Graph()
    g.parse(str(ttl_path), format="turtle")

    main_movies = set(g.subjects(SCHEMA.aggregateRating, None))
    all_movies = set(g.subjects(RDF.type, SCHEMA.Movie))
    in_degree = Counter(g.objects(None, SCHEMA.isSimilarTo))

    min_tag_freq = 2 if len(main_movies) >= 2 else 1
    keyword_counts = Counter(str(k).strip().lower() for _, k in g.subject_objects(SCHEMA.keywords))
    shared_keywords = {k for k, cnt in keyword_counts.items() if cnt >= min_tag_freq}

    director_names_lower = {
        _label_from_graph(g, d_uri).strip().lower() for d_uri in g.objects(None, SCHEMA.director)
    }

    net = Network(
        height="98vh",
        width="100%",
        bgcolor="#121212",
        font_color="#f3f4f6",
        directed=True,
        cdn_resources="in_line",
    )
    net.barnes_hut(gravity=-6000, central_gravity=0.25, spring_length=165, spring_strength=0.04)

    added_nodes = set()
    node_meta = {}
    edge_meta = {}

    for m_uri in all_movies:
        m_id = str(m_uri)
        title = _label_from_graph(g, m_uri)
        is_main = m_uri in main_movies

        if is_main:
            awards_cnt = len(list(g.objects(m_uri, SCHEMA.award)))
            tooltip = f"{title}\nType: Main movie (IMDb + Wikidata + MovieLens)\nAwards (Wikidata): {awards_cnt}\nURI: {m_id}"
            img_url = next((str(u) for u in g.objects(m_uri, SCHEMA.image)), None)
            imdb_id = m_id.rstrip("/").split("/")[-1]
            poster_src = get_poster_data_uri(img_url, imdb_id) if img_url else None
            resolved_img = poster_src or img_url

            if resolved_img:
                net.add_node(
                    m_id,
                    label=title,
                    title=tooltip,
                    shape="circularImage",
                    image=resolved_img,
                    color={"background": "#f5c518", "border": "#f5c518", "highlight": {"border": "#ffffff"}},
                    borderWidth=4,
                    size=34,
                    font={"size": 16, "color": "#ffffff", "bold": True},
                )
            else:
                net.add_node(
                    m_id,
                    label=title,
                    title=tooltip,
                    color={"background": "#f5c518", "border": "#ffffff"},
                    size=30,
                    shape="dot",
                    font={"size": 16, "color": "#ffffff", "bold": True},
                )
            node_meta[m_id] = {"kind": "main"}
        else:
            recs = in_degree.get(m_uri, 0)
            tooltip = f"{title}\nType: Recommended movie (MovieLens Top 5)\nRecommended by: {recs} movie(s)\nURI: {m_id}"
            net.add_node(
                m_id,
                label=title,
                title=tooltip,
                color={"background": "#3b82f6", "border": "#93c5fd"},
                size=14 + recs * 5,
                shape="dot",
                font={"size": 12, "color": "#e5e7eb"},
            )
            node_meta[m_id] = {"kind": "neighbor", "recs": recs}
        added_nodes.add(m_id)

    sim_pairs = set(g.subject_objects(SCHEMA.isSimilarTo))
    for src, dst in sim_pairs:
        src_id, dst_id = str(src), str(dst)
        if src_id in added_nodes and dst_id in added_nodes:
            is_mutual = (dst, src) in sim_pairs
            rel_kind = "similar_main" if (src in main_movies and dst in main_movies) else "similar_neighbor"
            eid = f"e{len(edge_meta)}"
            net.add_edge(
                src_id,
                dst_id,
                id=eid,
                title="isSimilarTo (mutual)" if is_mutual else "isSimilarTo (one-way)",
                color="#ec4899" if is_mutual else "#60a5fa",
                width=3.5 if is_mutual else 1.6,
                arrows="to",
            )
            edge_meta[eid] = {"rel": rel_kind, "mutual": is_mutual}

    for movie_uri, dir_uri in g.subject_objects(SCHEMA.director):
        m_id, d_id = str(movie_uri), str(dir_uri)
        if m_id not in added_nodes:
            continue
        if d_id not in added_nodes:
            d_name = _label_from_graph(g, dir_uri)
            net.add_node(
                d_id,
                label=d_name,
                title=f"Director: {d_name}\nURI: {d_id}",
                color={"background": "#f97316", "border": "#fed7aa"},
                size=18,
                shape="diamond",
                font={"size": 13, "color": "#ffedd5"},
            )
            added_nodes.add(d_id)
            node_meta[d_id] = {"kind": "director"}
        eid = f"e{len(edge_meta)}"
        net.add_edge(m_id, d_id, id=eid, title="director", color="#fb923c", width=1.2, dashes=True, arrows="to")
        edge_meta[eid] = {"rel": "director"}

    for movie_uri, kw_lit in g.subject_objects(SCHEMA.keywords):
        kw_text = str(kw_lit).strip().lower()
        if kw_text not in shared_keywords:
            continue
        m_id = str(movie_uri)
        kw_id = f"theme::{kw_text}"
        if kw_id not in added_nodes:
            is_dir_tag = kw_text in director_names_lower
            extra = "\n(Note: matches a director name)" if is_dir_tag else ""
            net.add_node(
                kw_id,
                label=f"#{kw_text}",
                title=f"Shared tag (MovieLens): {kw_text}{extra}",
                color={"background": "#10b981", "border": "#a7f3d0"},
                size=13,
                shape="box",
                font={"size": 11, "color": "#ecfdf5"},
            )
            added_nodes.add(kw_id)
            node_meta[kw_id] = {"kind": "theme", "isDirectorTag": is_dir_tag}
        if m_id in added_nodes:
            eid = f"e{len(edge_meta)}"
            net.add_edge(m_id, kw_id, id=eid, title="hasTheme (MovieLens tag)", color="#34d399", width=1.2, arrows="to")
            edge_meta[eid] = {"rel": "theme"}

    html_content = net.generate_html(name=str(output_path), notebook=False)

    portal_link_html = (
        f'<a id="kg-portal-back" href="{html_lib.escape(portal_filename)}">&larr; Back to Movie Portal</a>'
        if portal_filename
        else ""
    )

    filter_panel_template = """
<style>
  html, body { margin: 0; padding: 0; background: #121212; overflow: hidden; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }
  #mynetwork { border: none !important; }
  #kg-control-panel {
    position: fixed; top: 14px; left: 14px; z-index: 9999; width: 280px;
    background: rgba(24, 24, 27, 0.92); backdrop-filter: blur(8px); color: #f3f4f6;
    border: 1px solid #3f3f46; border-top: 3px solid #f5c518; border-radius: 10px;
    padding: 12px 14px; box-shadow: 0 12px 30px rgba(0, 0, 0, 0.55); font-size: 12.5px; line-height: 1.4;
  }
  #kg-control-panel.kg-collapsed .kg-panel-body { display: none; }
  .kg-panel-header { display: flex; justify-content: space-between; align-items: center; gap: 8px; }
  .kg-panel-title { font-weight: 700; font-size: 13.5px; color: #f5c518; }
  .kg-btn { background: #27272a; color: #e4e4e7; border: 1px solid #52525b; border-radius: 6px; padding: 3px 9px; font-size: 11.5px; cursor: pointer; }
  .kg-btn:hover { background: #3f3f46; }
  .kg-panel-body { margin-top: 10px; padding-top: 10px; border-top: 1px solid #2e2e33; }
  .kg-group-label { font-size: 10.5px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.6px; color: #a1a1aa; margin: 8px 0 5px; }
  .kg-row { display: flex; align-items: center; gap: 8px; margin: 4px 0; cursor: pointer; user-select: none; }
  .kg-row.kg-indent { margin-left: 18px; font-size: 12px; color: #d4d4d8; }
  .kg-swatch { width: 11px; height: 11px; border-radius: 50%; flex-shrink: 0; display: inline-block; }
  .kg-swatch.diamond { border-radius: 2px; transform: rotate(45deg); width: 9px; height: 9px; margin: 0 1px; }
  .kg-swatch.tag { border-radius: 3px; height: 9px; }
  .kg-legend-line { display: inline-block; width: 14px; height: 3px; border-radius: 2px; flex-shrink: 0; }
  .kg-actions { display: flex; gap: 6px; margin-top: 10px; align-items: center; justify-content: space-between; }
  #kg-panel-stats { margin-top: 8px; padding-top: 6px; border-top: 1px solid #2e2e33; font-size: 11px; color: #a1a1aa; }
  #kg-portal-back {
    position: fixed; top: 14px; right: 14px; z-index: 9999;
    padding: 8px 14px; border-radius: 7px; background: #f5c518; color: #111;
    text-decoration: none; font-weight: 700; font-size: 13px;
    box-shadow: 0 6px 18px rgba(0, 0, 0, 0.45);
  }
  #kg-portal-back:hover { background: #ffd54f; }
</style>

__PORTAL_LINK__
<div id="kg-control-panel">
  <div class="kg-panel-header">
    <span class="kg-panel-title">Graph Filters &amp; Legend</span>
    <button type="button" class="kg-btn" id="kg-panel-toggle">Collapse</button>
  </div>
  <div class="kg-panel-body">
    <div class="kg-group-label">Layers &amp; Relations</div>

    <label class="kg-row">
      <input type="checkbox" id="kg-f-main-sim" checked />
      <span class="kg-swatch" style="background:#f5c518;border:1px solid #fff;"></span>
      <span>Links between main movies</span>
    </label>

    <label class="kg-row">
      <input type="checkbox" id="kg-f-neighbors" checked />
      <span class="kg-swatch" style="background:#3b82f6;"></span>
      <span>Recommended neighbors (MovieLens)</span>
    </label>
    <label class="kg-row kg-indent">
      <input type="checkbox" id="kg-f-hubs" />
      <span>Hubs only (recommended &ge; 2&times;)</span>
    </label>

    <label class="kg-row">
      <input type="checkbox" id="kg-f-directors" checked />
      <span class="kg-swatch diamond" style="background:#f97316;"></span>
      <span>Directors (Wikidata)</span>
    </label>

    <label class="kg-row">
      <input type="checkbox" id="kg-f-themes" checked />
      <span class="kg-swatch tag" style="background:#10b981;"></span>
      <span>Shared tags (MovieLens)</span>
    </label>
    <label class="kg-row kg-indent">
      <input type="checkbox" id="kg-f-hide-dir-tags" checked />
      <span>Hide director-name tags</span>
    </label>

    <div class="kg-group-label">isSimilarTo Edges</div>
    <div class="kg-row" style="cursor:default;font-size:11.5px;color:#d4d4d8;">
      <span class="kg-legend-line" style="background:#60a5fa;"></span>
      <span>one-way (A &rarr; B)</span>
    </div>
    <div class="kg-row" style="cursor:default;font-size:11.5px;color:#d4d4d8;">
      <span class="kg-legend-line" style="background:#ec4899;height:4px;"></span>
      <span>mutual (A &harr; B)</span>
    </div>

    <div class="kg-actions">
      <label class="kg-row" style="margin:0;">
        <input type="checkbox" id="kg-f-physics" checked />
        <span>Physics</span>
      </label>
      <button type="button" class="kg-btn" id="kg-fit-btn">Fit view</button>
    </div>

    <div id="kg-panel-stats">Loading stats...</div>
  </div>
</div>

<script>
(function () {
  const NODE_META = __NODE_META__;
  const EDGE_META = __EDGE_META__;

  function applyFilters() {
    if (typeof nodes === "undefined" || typeof edges === "undefined") return;

    const showMainSim = document.getElementById("kg-f-main-sim").checked;
    const showNeighbors = document.getElementById("kg-f-neighbors").checked;
    const hubsOnly = document.getElementById("kg-f-hubs").checked;
    const showDirectors = document.getElementById("kg-f-directors").checked;
    const showThemes = document.getElementById("kg-f-themes").checked;
    const hideDirTags = document.getElementById("kg-f-hide-dir-tags").checked;

    const allNodesList = nodes.get();
    const allEdgesList = edges.get();
    const visibleMovies = new Set();

    for (const n of allNodesList) {
      const meta = NODE_META[n.id] || {};
      if (meta.kind === "main") {
        visibleMovies.add(n.id);
      } else if (meta.kind === "neighbor" && showNeighbors && (!hubsOnly || meta.recs >= 2)) {
        visibleMovies.add(n.id);
      }
    }

    const visibleNodes = new Set(visibleMovies);
    for (const e of allEdgesList) {
      const em = EDGE_META[e.id] || {};
      const tm = NODE_META[e.to] || {};
      if (em.rel === "director" && showDirectors && visibleMovies.has(e.from)) {
        visibleNodes.add(e.to);
      } else if (
        em.rel === "theme" &&
        showThemes &&
        (!hideDirTags || !tm.isDirectorTag) &&
        visibleMovies.has(e.from)
      ) {
        visibleNodes.add(e.to);
      }
    }

    const nodeUpdates = allNodesList.map((n) => ({ id: n.id, hidden: !visibleNodes.has(n.id) }));
    const edgeUpdates = allEdgesList.map((e) => {
      const em = EDGE_META[e.id] || {};
      let allowed = false;
      if (em.rel === "similar_main") allowed = showMainSim;
      else if (em.rel === "similar_neighbor") allowed = showNeighbors;
      else if (em.rel === "director") allowed = showDirectors;
      else if (em.rel === "theme") {
        const tm = NODE_META[e.to] || {};
        allowed = showThemes && (!hideDirTags || !tm.isDirectorTag);
      }
      const bothVisible = visibleNodes.has(e.from) && visibleNodes.has(e.to);
      return { id: e.id, hidden: !(allowed && bothVisible) };
    });

    nodes.update(nodeUpdates);
    edges.update(edgeUpdates);

    const visN = nodeUpdates.filter((u) => !u.hidden).length;
    const visE = edgeUpdates.filter((u) => !u.hidden).length;
    document.getElementById("kg-panel-stats").textContent =
      "Visible: " + visN + " nodes, " + visE + " edges";
  }

  function initKgPanel() {
    const panel = document.getElementById("kg-control-panel");
    const toggleBtn = document.getElementById("kg-panel-toggle");
    const fitBtn = document.getElementById("kg-fit-btn");
    const physicsCb = document.getElementById("kg-f-physics");
    const neighborsCb = document.getElementById("kg-f-neighbors");
    const hubsCb = document.getElementById("kg-f-hubs");
    const themesCb = document.getElementById("kg-f-themes");
    const hideDirTagsCb = document.getElementById("kg-f-hide-dir-tags");

    function syncDisabled() {
      hubsCb.disabled = !neighborsCb.checked;
      hideDirTagsCb.disabled = !themesCb.checked;
    }

    [
      "kg-f-main-sim",
      "kg-f-neighbors",
      "kg-f-hubs",
      "kg-f-directors",
      "kg-f-themes",
      "kg-f-hide-dir-tags",
    ].forEach((id) => {
      document.getElementById(id).addEventListener("change", () => {
        syncDisabled();
        applyFilters();
      });
    });

    physicsCb.addEventListener("change", () => {
      if (typeof network !== "undefined") {
        network.setOptions({ physics: { enabled: physicsCb.checked } });
      }
    });

    fitBtn.addEventListener("click", () => {
      if (typeof network !== "undefined") {
        network.fit({ animation: { duration: 400, easingFunction: "easeInOutQuad" } });
      }
    });

    toggleBtn.addEventListener("click", () => {
      const collapsed = panel.classList.toggle("kg-collapsed");
      toggleBtn.textContent = collapsed ? "Filters" : "Collapse";
    });

    syncDisabled();
    applyFilters();
  }

  if (document.readyState === "complete") {
    setTimeout(initKgPanel, 50);
  } else {
    window.addEventListener("load", () => setTimeout(initKgPanel, 50));
  }
})();
</script>
"""

    panel_html = (
        filter_panel_template
        .replace("__PORTAL_LINK__", portal_link_html)
        .replace("__NODE_META__", json.dumps(node_meta, ensure_ascii=False))
        .replace("__EDGE_META__", json.dumps(edge_meta, ensure_ascii=False))
    )
    if "</body>" in html_content:
        html_content = html_content.replace("</body>", f"{panel_html}\n</body>", 1)

    output_path.write_text(html_content, encoding="utf-8")
    print(f"Saved graph visualization: {output_path} ({len(net.nodes)} nodes, {len(net.edges)} edges, {len(shared_keywords)} shared tags)")
    return output_path


def _load_poster(g: Graph, movie_uri, imdb_id: str) -> str:
    cached = POSTERS_DIR / f"{imdb_id}.jpg"
    if cached.exists():
        b64 = base64.b64encode(cached.read_bytes()).decode("ascii")
        return f"data:image/jpeg;base64,{b64}"
    return next((str(u) for u in g.objects(movie_uri, SCHEMA.image)), "")


def _same_as_label(url: str) -> str:
    low = url.lower()
    if "wikidata.org" in low:
        return "Wikidata"
    if "wikipedia.org" in low:
        return "Wikipedia"
    return "External link"


def build_portal_from_ttl(
    ttl_path: Path,
    output_path: Path,
    viz_filename: str,
    include_microdata_link: bool = False,
) -> Path:
    """Generate a standalone HTML movie portal directly from the extracted Turtle graph."""
    g = Graph()
    g.parse(str(ttl_path), format="turtle")

    main_movies = sorted(set(g.subjects(SCHEMA.aggregateRating, None)), key=lambda u: _label_from_graph(g, u))
    main_set = set(main_movies)
    sim_pairs = set(g.subject_objects(SCHEMA.isSimilarTo))

    incoming_from_main: dict[str, list[dict]] = {}
    for src, dst in sim_pairs:
        if src in main_set:
            incoming_from_main.setdefault(str(dst), []).append({
                "id": str(src),
                "title": _label_from_graph(g, src),
            })

    movies_payload = []
    for m_uri in main_movies:
        m_id = str(m_uri)
        imdb_id = m_id.rstrip("/").split("/")[-1]

        directors = []
        seen_dirs = set()
        for d_uri in g.objects(m_uri, SCHEMA.director):
            d_key = str(d_uri)
            if d_key in seen_dirs:
                continue
            seen_dirs.add(d_key)
            d_url = next((str(u) for u in g.objects(d_uri, SCHEMA.url)), d_key)
            directors.append({"name": _label_from_graph(g, d_uri), "url": d_url})

        agg = next(g.objects(m_uri, SCHEMA.aggregateRating), None)
        ml_rating = str(next(g.objects(agg, SCHEMA.ratingValue), "")) if agg is not None else ""
        ml_count = str(next(g.objects(agg, SCHEMA.ratingCount), "")) if agg is not None else ""

        props = {}
        for p_node in g.objects(m_uri, SCHEMA.additionalProperty):
            p_name = str(next(g.objects(p_node, SCHEMA.name), ""))
            p_val = str(next(g.objects(p_node, SCHEMA.value), ""))
            if p_name:
                props[p_name] = p_val

        similar = []
        for dst in g.objects(m_uri, SCHEMA.isSimilarTo):
            dst_id = str(dst)
            dst_dirs = sorted({_label_from_graph(g, d) for d in g.objects(dst, SCHEMA.director)})
            similar.append({
                "id": dst_id,
                "title": _label_from_graph(g, dst),
                "url": next((str(u) for u in g.objects(dst, SCHEMA.url)), dst_id),
                "directors": dst_dirs,
                "isMutual": (dst, m_uri) in sim_pairs,
                "isMain": dst in main_set,
            })
        similar.sort(key=lambda x: (not x["isMain"], not x["isMutual"], x["title"]))

        same_as = sorted(
            ({"label": _same_as_label(str(u)), "url": str(u)} for u in g.objects(m_uri, SCHEMA.sameAs)),
            key=lambda x: x["label"],
        )

        movies_payload.append({
            "id": m_id,
            "imdbId": imdb_id,
            "title": _label_from_graph(g, m_uri),
            "url": next((str(u) for u in g.objects(m_uri, SCHEMA.url)), m_id),
            "datePublished": str(next(g.objects(m_uri, SCHEMA.datePublished), "")),
            "description": str(next(g.objects(m_uri, SCHEMA.description), "")),
            "genres": sorted({str(x) for x in g.objects(m_uri, SCHEMA.genre)}),
            "directors": directors,
            "sameAs": same_as,
            "awards": sorted({str(x) for x in g.objects(m_uri, SCHEMA.award)}),
            "keywords": sorted({str(x) for x in g.objects(m_uri, SCHEMA.keywords)}),
            "mlRating": ml_rating,
            "mlCount": ml_count,
            "budget": props.get("Budget (USD)", "N/A"),
            "boxOffice": props.get("Box Office (USD)", "N/A"),
            "polarizationStd": props.get("MovieLens Rating Polarization (StdDev)", ""),
            "poster": _load_poster(g, m_uri, imdb_id),
            "similar": similar,
            "recommendedBy": sorted(incoming_from_main.get(m_id, []), key=lambda x: x["title"]),
        })

    payload = {
        "stats": {
            "triples": len(g),
            "mainMovies": len(main_movies),
            "allMovies": len(set(g.subjects(RDF.type, SCHEMA.Movie))),
            "persons": len(set(g.subjects(RDF.type, SCHEMA.Person))),
        },
        "vizFile": viz_filename,
        "includeMicrodataLink": include_microdata_link,
        "movies": movies_payload,
    }
    safe_json = json.dumps(payload, ensure_ascii=False).replace("</", r"<\/")

    html_template = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Movie Knowledge Graph Portal</title>
<style>
  :root {
    --bg: #0f0f12; --panel: #18181c; --card: #202026; --border: #2f2f37;
    --gold: #f5c518; --text: #f3f4f6; --muted: #a1a1aa; --blue: #60a5fa;
    --green: #34d399; --pink: #ec4899;
  }
  * { box-sizing: border-box; }
  body { margin: 0; background: var(--bg); color: var(--text); font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; line-height: 1.5; }
  header { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 12px; padding: 14px 22px; background: var(--panel); border-bottom: 1px solid var(--border); }
  .brand { display: flex; align-items: center; gap: 12px; }
  .brand-mark { background: var(--gold); color: #111; font-weight: 800; font-size: 13px; padding: 4px 9px; border-radius: 5px; letter-spacing: 0.4px; }
  .brand-title { font-size: 16px; font-weight: 700; }
  .stats-line { font-size: 12px; color: var(--muted); }
  .viz-link { display: inline-flex; align-items: center; gap: 6px; padding: 8px 14px; border-radius: 7px; background: var(--gold); color: #111; text-decoration: none; font-weight: 700; font-size: 13px; }
  .viz-link:hover { background: #ffd54f; }
  .layout { display: grid; grid-template-columns: 280px 1fr; min-height: calc(100vh - 64px); }
  aside { background: var(--panel); border-right: 1px solid var(--border); padding: 16px 12px; }
  .aside-label { font-size: 11px; text-transform: uppercase; letter-spacing: 0.7px; color: var(--muted); padding: 0 8px 8px; font-weight: 700; }
  .movie-btn { width: 100%; display: flex; align-items: center; gap: 10px; padding: 9px 10px; margin-bottom: 6px; background: transparent; border: 1px solid transparent; border-radius: 8px; color: var(--text); text-align: left; cursor: pointer; transition: background 0.15s ease, border-color 0.15s ease; }
  .movie-btn:hover { background: #222229; }
  .movie-btn.active { background: #27251a; border-color: var(--gold); }
  .thumb { width: 38px; height: 38px; border-radius: 50%; object-fit: cover; border: 2px solid var(--border); flex-shrink: 0; background: #2a2a32; }
  .movie-btn.active .thumb { border-color: var(--gold); }
  .btn-title { font-size: 13.5px; font-weight: 600; }
  .btn-sub { font-size: 11.5px; color: var(--muted); }
  main { padding: 26px 32px; max-width: 1080px; }
  .hero { display: flex; gap: 24px; align-items: flex-start; margin-bottom: 24px; flex-wrap: wrap; }
  .poster-lg { width: 164px; height: 164px; border-radius: 12px; object-fit: cover; border: 2px solid var(--gold); background: #222; flex-shrink: 0; }
  .hero-body { flex: 1; min-width: 260px; }
  h1 { margin: 0 0 6px; font-size: 28px; line-height: 1.2; }
  .meta-line { font-size: 13.5px; color: var(--muted); margin-bottom: 10px; }
  .desc { margin: 0 0 12px; color: #e4e4e7; font-size: 14.5px; }
  .ext-links { display: flex; flex-wrap: wrap; gap: 10px; }
  .ext-chip { font-size: 12.5px; font-weight: 600; color: var(--blue); text-decoration: none; background: #1a2232; border: 1px solid #2b3a55; padding: 4px 10px; border-radius: 6px; }
  .ext-chip:hover { text-decoration: underline; }
  .grid-4 { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 12px; margin-bottom: 20px; }
  @media (max-width: 960px) { .grid-4 { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
  .metric { background: var(--card); border: 1px solid var(--border); border-radius: 9px; padding: 12px 14px; }
  .metric-k { font-size: 11px; text-transform: uppercase; letter-spacing: 0.5px; color: var(--muted); }
  .metric-v { font-size: 18px; font-weight: 700; margin-top: 4px; }
  .metric-s { font-size: 12px; color: var(--muted); margin-top: 2px; }
  .section { background: var(--panel); border: 1px solid var(--border); border-radius: 10px; padding: 16px 18px; margin-bottom: 16px; }
  .section h2 { margin: 0 0 10px; font-size: 13px; text-transform: uppercase; letter-spacing: 0.6px; color: var(--gold); }
  .pills { display: flex; flex-wrap: wrap; gap: 7px; }
  .pill { background: #282419; border: 1px solid #4b3f1d; color: #fde68a; padding: 3px 10px; border-radius: 999px; font-size: 12.5px; }
  .genre-pill { background: #1f2937; border: 1px solid #374151; color: #e5e7eb; padding: 2px 9px; border-radius: 999px; font-size: 12px; }
  .sim-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(260px, 1fr)); gap: 10px; }
  .sim-card { background: var(--card); border: 1px solid var(--border); border-left: 3px solid var(--blue); border-radius: 8px; padding: 11px 12px; }
  .sim-card.mutual { border-left-color: var(--pink); }
  .sim-title-row { display: flex; justify-content: space-between; align-items: flex-start; gap: 8px; }
  .sim-link { color: var(--text); text-decoration: none; font-weight: 700; font-size: 13.5px; }
  .sim-link:hover { color: var(--gold); text-decoration: underline; }
  .badge { font-size: 10.5px; font-weight: 700; padding: 2px 6px; border-radius: 4px; white-space: nowrap; }
  .badge-uni { background: #1e2a3a; color: var(--blue); }
  .badge-mut { background: #361c2a; color: var(--pink); }
  .sim-meta { font-size: 12px; color: var(--muted); margin-top: 4px; }
  .portal-jump { margin-top: 7px; background: transparent; border: 1px solid #444; color: #e4e4e7; border-radius: 5px; padding: 2px 8px; font-size: 11.5px; cursor: pointer; }
  .portal-jump:hover { border-color: var(--gold); color: var(--gold); }
  .awards-list { margin: 0; padding-left: 18px; font-size: 13px; color: #e4e4e7; columns: 2; gap: 20px; }
  .awards-list li { margin-bottom: 4px; break-inside: avoid; }
  .empty-note { color: var(--muted); font-size: 13px; margin: 0; }
  @media (max-width: 820px) {
    .layout { grid-template-columns: 1fr; }
    aside { border-right: none; border-bottom: 1px solid var(--border); }
    .awards-list { columns: 1; }
    main { padding: 18px; }
  }
</style>
</head>
<body>
<header>
  <div class="brand">
    <span class="brand-mark">KG</span>
    <div>
      <div class="brand-title">Movie Knowledge Graph Portal</div>
      <div class="stats-line" id="kg-stats"></div>
    </div>
  </div>
  <a class="viz-link" id="viz-link" href="#">Open interactive PyVis graph &nearr;</a>
</header>

<div class="layout">
  <aside>
    <div class="aside-label">Movies in Graph</div>
    <div id="movie-list"></div>
  </aside>
  <main id="movie-detail"></main>
</div>

<script>
const DATA = __PORTAL_DATA__;
let activeId = DATA.movies.length ? DATA.movies[0].id : null;

function esc(str) {
  return String(str ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function polarizationInfo(stdStr) {
  const v = parseFloat(stdStr);
  if (isNaN(v)) return "N/A";
  if (v >= 1.05) return "High (divisive)";
  if (v >= 0.85) return "Moderate";
  return "Low (strong consensus)";
}

function renderSidebar() {
  const listEl = document.getElementById("movie-list");
  listEl.innerHTML = DATA.movies.map(m => {
    const year = m.datePublished ? m.datePublished.slice(0, 4) : "";
    const thumb = m.poster
      ? `<img class="thumb" src="${esc(m.poster)}" alt="${esc(m.title)}" />`
      : `<div class="thumb"></div>`;
    return `
      <button type="button" class="movie-btn ${m.id === activeId ? "active" : ""}" onclick="selectMovie('${esc(m.id)}')">
        ${thumb}
        <div>
          <div class="btn-title">${esc(m.title)}</div>
          <div class="btn-sub">${esc(year)}${m.mlRating ? " | ML " + esc(m.mlRating) + "/5" : ""}</div>
        </div>
      </button>`;
  }).join("");
}

function renderDetail() {
  const el = document.getElementById("movie-detail");
  const m = DATA.movies.find(x => x.id === activeId);
  if (!m) {
    el.innerHTML = `<p class="empty-note">No movies found in the RDF graph.</p>`;
    return;
  }

  const dirsHtml = m.directors.length
    ? m.directors.map(d => `<a class="ext-chip" href="${esc(d.url)}" target="_blank" rel="noopener noreferrer">${esc(d.name)}</a>`).join(" ")
    : "N/A";

  const extLinkItems = [
    `<a class="ext-chip" href="${esc(m.url)}" target="_blank" rel="noopener noreferrer">IMDb (${esc(m.imdbId)})</a>`,
    `<a class="ext-chip" href="rdf/graph_${esc(m.imdbId)}.ttl" target="_blank" rel="noopener noreferrer">RDF Turtle (.ttl)</a>`,
  ];
  if (DATA.includeMicrodataLink) {
    extLinkItems.push(`<a class="ext-chip" href="annotated/annotated_${esc(m.imdbId)}.html" target="_blank" rel="noopener noreferrer">Microdata HTML</a>`);
  }
  m.sameAs.forEach(s => {
    extLinkItems.push(`<a class="ext-chip" href="${esc(s.url)}" target="_blank" rel="noopener noreferrer">${esc(s.label)}</a>`);
  });
  const extLinks = extLinkItems.join("");

  const genresHtml = m.genres.map(g => `<span class="genre-pill">${esc(g)}</span>`).join(" ");
  const keywordsHtml = m.keywords.length
    ? m.keywords.map(k => `<span class="pill">#${esc(k)}</span>`).join("")
    : `<p class="empty-note">No community tags available.</p>`;

  const incomingHtml = m.recommendedBy.length
    ? `<div class="section">
         <h2>Recommended By (Incoming Links)</h2>
         <div class="pills">
           ${m.recommendedBy.map(src => `<button type="button" class="portal-jump" onclick="selectMovie('${esc(src.id)}')">&larr; ${esc(src.title)}</button>`).join("")}
         </div>
       </div>`
    : "";

  const similarHtml = m.similar.map(s => {
    const badge = s.isMutual
      ? `<span class="badge badge-mut">&harr; mutual</span>`
      : `<span class="badge badge-uni">&rarr; one-way</span>`;
    const jump = s.isMain
      ? `<button type="button" class="portal-jump" onclick="selectMovie('${esc(s.id)}')">Open in portal</button>`
      : "";
    const dirLine = s.directors.length ? "dir. " + s.directors.join(", ") : "director unknown";
    return `
      <div class="sim-card ${s.isMutual ? "mutual" : ""}">
        <div class="sim-title-row">
          <a class="sim-link" href="${esc(s.url)}" target="_blank" rel="noopener noreferrer">${esc(s.title)}</a>
          ${badge}
        </div>
        <div class="sim-meta">${esc(dirLine)}</div>
        ${jump}
      </div>`;
  }).join("");

  const awardsHtml = m.awards.length
    ? `<ul class="awards-list">${m.awards.map(a => `<li>${esc(a)}</li>`).join("")}</ul>`
    : `<p class="empty-note">No awards listed in Wikidata for this title.</p>`;

  const posterEl = m.poster ? `<img class="poster-lg" src="${esc(m.poster)}" alt="${esc(m.title)}" />` : "";
  const ml10 = m.mlRating ? (parseFloat(m.mlRating) * 2).toFixed(2) : "";

  el.innerHTML = `
    <div class="hero">
      ${posterEl}
      <div class="hero-body">
        <h1>${esc(m.title)}</h1>
        <div class="meta-line">Release: ${esc(m.datePublished || "N/A")} | ${genresHtml}</div>
        <p class="desc">${esc(m.description)}</p>
        <div class="ext-links">${extLinks}</div>
      </div>
    </div>

    <div class="grid-4">
      <div class="metric">
        <div class="metric-k">MovieLens Rating</div>
        <div class="metric-v">${esc(m.mlRating || "N/A")}/5</div>
        <div class="metric-s">${ml10 ? esc(ml10) + "/10 | " : ""}${esc(m.mlCount || "0")} votes</div>
      </div>
      <div class="metric">
        <div class="metric-k">Polarization (StdDev)</div>
        <div class="metric-v">${esc(m.polarizationStd || "N/A")}</div>
        <div class="metric-s">${esc(polarizationInfo(m.polarizationStd))}</div>
      </div>
      <div class="metric">
        <div class="metric-k">Budget (Wikidata)</div>
        <div class="metric-v">${esc(m.budget)}</div>
        <div class="metric-s">USD</div>
      </div>
      <div class="metric">
        <div class="metric-k">Box Office (Wikidata)</div>
        <div class="metric-v">${esc(m.boxOffice)}</div>
        <div class="metric-s">USD</div>
      </div>
    </div>

    <div class="section">
      <h2>Director (Wikidata)</h2>
      <div>${dirsHtml}</div>
    </div>

    <div class="section">
      <h2>Community Themes (MovieLens)</h2>
      <div class="pills">${keywordsHtml}</div>
    </div>

    <div class="section">
      <h2>Top 5 Similar Movies (isSimilarTo)</h2>
      <div class="sim-grid">${similarHtml}</div>
    </div>

    ${incomingHtml}

    <div class="section">
      <h2>Awards (Wikidata: ${m.awards.length})</h2>
      ${awardsHtml}
    </div>
  `;
}

function selectMovie(id) {
  activeId = id;
  renderSidebar();
  renderDetail();
}

document.getElementById("kg-stats").textContent =
  `${DATA.stats.triples} RDF triples | ${DATA.stats.mainMovies} main movies | ${DATA.stats.allMovies} total movies | ${DATA.stats.persons} persons`;
document.getElementById("viz-link").href = DATA.vizFile;
renderSidebar();
renderDetail();
</script>
</body>
</html>
"""

    output_path.write_text(html_template.replace("__PORTAL_DATA__", safe_json), encoding="utf-8")
    print(f"Saved web portal: {output_path}")
    return output_path


# ---------------------------------------------------------------------------
# 7. Pipeline Orchestrator and CLI Entry Point
# ---------------------------------------------------------------------------

def run_pipeline(
    imdb_urls: list[str],
    project_name: str = DEFAULT_PROJECT_NAME,
    offline_mode: bool = False,
    include_microdata_link: bool = False,
) -> dict:
    """Run the complete end-to-end IMDb movie knowledge graph pipeline."""
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    ANNOTATED_DIR.mkdir(parents=True, exist_ok=True)
    RDF_DIR.mkdir(parents=True, exist_ok=True)
    merged_ttl_path = OUTPUT_DIR / f"{project_name}_knowledge_graph.ttl"
    viz_path = OUTPUT_DIR / f"{project_name}_knowledge_graph_viz.html"
    portal_path = OUTPUT_DIR / f"{project_name}_portal.html"

    ml_engine = build_movielens_engine()
    movie_pages = asyncio.run(fetch_imdb_pages(imdb_urls, offline_mode=offline_mode))
    movies = [extract_movie_data(html_text, imdb_id) for imdb_id, html_text in movie_pages.items()]

    movie_ids = [m["imdb_id"] for m in movies]
    wikidata_movies = preload_wikidata_movies(movie_ids, offline_mode=offline_mode)
    movielens_movies = {
        m["imdb_id"]: query_movielens_for_movie(ml_engine, m["imdb_id"], imdb_rating=m["imdb_rating"])
        for m in movies
    }

    main_ids = set(movie_ids)
    neighbor_ids = sorted({
        sim["imdb_id"]
        for ml_data in movielens_movies.values()
        if ml_data.get("found")
        for sim in ml_data["similar_movies"]
        if sim["imdb_id"] not in main_ids
    })
    wikidata_neighbors = preload_wikidata_movies(neighbor_ids, offline_mode=offline_mode)
    all_wikidata = {**wikidata_movies, **wikidata_neighbors}

    print(f"Loaded {len(movies)} main movies and {len(neighbor_ids)} unique neighbor movies ({len(all_wikidata)} total in Wikidata).")

    for m in movies:
        iid = m["imdb_id"]
        enriched_html = inject_movie_microdata_and_tooltip(
            html_text=movie_pages[iid],
            movie=m,
            wd=wikidata_movies[iid],
            ml=movielens_movies[iid],
            wd_lookup=all_wikidata,
        )
        out_path = ANNOTATED_DIR / f"annotated_{iid}.html"
        out_path.write_text(enriched_html, encoding="utf-8")
        print(f"Generated {out_path} ({len(enriched_html):,} chars)")

    extract_rdf_from_annotated_pages(movies, merged_ttl_path)
    report = validate_knowledge_graph(merged_ttl_path)
    run_sparql_use_cases(merged_ttl_path)
    build_graph_visualization(merged_ttl_path, viz_path, portal_filename=portal_path.name)
    build_portal_from_ttl(
        merged_ttl_path,
        portal_path,
        viz_filename=viz_path.name,
        include_microdata_link=include_microdata_link,
    )

    return {
        "ttl": merged_ttl_path,
        "viz": viz_path,
        "portal": portal_path,
        "validation": report,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build an enriched IMDb Movie Knowledge Graph.")
    parser.add_argument(
        "--project",
        default=DEFAULT_PROJECT_NAME,
        help="Prefix for generated output files (default: tarantino).",
    )
    parser.add_argument(
        "--urls",
        nargs="+",
        default=DEFAULT_MOVIE_URLS,
        help="One or more IMDb title URLs to process.",
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Use only locally cached IMDb and Wikidata files without network requests.",
    )
    parser.add_argument(
        "--include-microdata-link",
        action="store_true",
        help="Include links to local annotated_*.html files inside the generated portal.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_pipeline(
        imdb_urls=args.urls,
        project_name=args.project,
        offline_mode=args.offline,
        include_microdata_link=args.include_microdata_link,
    )
