# IMDb Movie Knowledge Graph Enrichment

Automated pipeline that enriches IMDb movie pages with data from **Wikidata (SPARQL)** and **MovieLens (local RDF + item-based collaborative filtering)**, injects Schema.org Microdata (`Movie` + `Product`), extracts a unified RDF Knowledge Graph (`.ttl`), validates it, and builds both an interactive **PyVis network visualization** and a standalone **HTML portal**.

## Live Public Preview
- **Movie Portal:** `https://kMilos123.github.io/ /`
- **Interactive Graph (PyVis):** `https://kMilos123.github.io/KG_IMDB_Project_333094/output/tarantino_knowledge_graph_viz.html`

## Project Structure
- `movie_knowledge_graph.ipynb` — end-to-end Jupyter notebook (scraping, enrichment, Microdata injection, RDF extraction, validation, SPARQL use cases, visualization, portal)
- `output/tarantino_knowledge_graph.ttl` — merged RDF graph (Turtle)
- `output/graph_tt*.ttl` — per-movie extracted RDF graphs
- `output/tarantino_knowledge_graph_viz.html` — interactive PyVis graph with layer filters
- `output/tarantino_portal.html` — standalone web portal generated from RDF

## Quick Start
1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   playwright install chromium

# IMDb Movie Knowledge Graph Enrichment

[![Open Movie Portal](https://img.shields.io/badge/Live_Demo-Movie_Portal-f5c518?style=for-the-badge)](https://kmilos123.github.io/KG_IMDB_Procject_333094/output/tarantino_portal.html)
[![Open Interactive Graph](https://img.shields.io/badge/Live_Demo-Interactive_PyVis_Graph-3b82f6?style=for-the-badge)](https://kmilos123.github.io/KG_IMDB_Procject_333094/output/tarantino_knowledge_graph_viz.html)