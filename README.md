# IMDb Movie Knowledge Graph Enrichment

[![Open Movie Portal](https://img.shields.io/badge/Live_Demo-Movie_Portal-f5c518?style=for-the-badge)](https://kmilos123.github.io/KG_IMDB_Project_333094/output/tarantino_portal.html)
[![Open Interactive Graph](https://img.shields.io/badge/Live_Demo-Interactive_PyVis_Graph-3b82f6?style=for-the-badge)](https://kmilos123.github.io/KG_IMDB_Project_333094/output/tarantino_knowledge_graph_viz.html)

Automated pipeline that enriches IMDb movie pages with data from **Wikidata (SPARQL)** and **MovieLens (local RDF + item-based collaborative filtering)**, injects Schema.org Microdata (`Movie` + `Product`), extracts a unified RDF Knowledge Graph (`.ttl`), validates it, and builds both an interactive **PyVis network visualization** and a standalone **HTML portal**.

## Project Structure
- `movie_knowledge_graph.ipynb` — end-to-end Jupyter notebook (scraping, enrichment, Microdata injection, RDF extraction, validation, SPARQL use cases, visualization, portal)
- `pipeline.py` — standalone CLI script equivalent to the notebook
- `output/tarantino_knowledge_graph.ttl` — merged RDF graph (Turtle)
- `output/graph_tt*.ttl` — per-movie extracted RDF graphs
- `output/tarantino_knowledge_graph_viz.html` — interactive PyVis graph with layer filters
- `output/tarantino_portal.html` — standalone web portal generated from RDF

## Architecture & Data Model

### Pipeline Architecture

```mermaid
flowchart LR
    A["IMDb Movie URLs<br/>(imdb.com/title/*)"] --> B["Playwright Scraper<br/>+ JSON-LD Extractor"]
    B --> C["Wikidata SPARQL<br/>(directors, awards, financials)"]
    B --> D["MovieLens Local RDF<br/>(ratings, tags, Top-5 similarity)"]
    D -->|"1-hop neighbors"| C
    B & C & D --> E["HTML Microdata Injection<br/>(schema:Movie + schema:Product)"]
    E --> F["extruct + rdflib<br/>Unified RDF Graph (.ttl)"]
    F --> G["Local RDF Validator"]
    F --> H["SPARQL Use Cases"]
    F --> I["PyVis Interactive Graph"]
    F --> J["Standalone HTML Portal"]
```

### RDF Knowledge Graph Data Model

```mermaid
graph TD
    M["Main Movie<br/>schema:Movie, schema:Product"]
    N["Recommended Movie<br/>schema:Movie"]
    P["Director<br/>schema:Person"]
    R["Community Rating<br/>schema:AggregateRating"]
    PV["Metrics (Budget, Box Office, StdDev)<br/>schema:PropertyValue"]
    EXT["External Entity<br/>Wikidata / Wikipedia"]

    M -->|"schema:director"| P
    N -->|"schema:director"| P
    M -->|"schema:isSimilarTo"| N
    M -->|"schema:aggregateRating"| R
    M -->|"schema:additionalProperty"| PV
    M -->|"schema:sameAs"| EXT
    M -.->|"schema:keywords, schema:award, schema:genre"| LIT["Literals"]
```

## Quick Start
1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   playwright install chromium
   ```
2. Run via the standalone CLI script:
   ```bash
   python pipeline.py
   ```
   Or test on any custom list of IMDb movie URLs:
   ```bash
   python pipeline.py --project custom --urls https://www.imdb.com/title/tt0209144/ https://www.imdb.com/title/tt0468569/
   ```
3. Alternatively, open `movie_knowledge_graph.ipynb`, edit `PROJECT_NAME` and `MOVIE_URLS` in section `# 1.1`, and run all cells.