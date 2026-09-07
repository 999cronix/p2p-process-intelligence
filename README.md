# End-to-End Process Intelligence: Procure-to-Pay mit Databricks & Celonis

**Repository:** https://github.com/999cronix/p2p-process-intelligence

Portfolio-Projekt für die Bewerbung als **Senior Process Mining Consultant / Process Mining Data Analyst**.
Es bildet den vollständigen Lebenszyklus eines Enterprise-Process-Mining-Vorhabens im
**Procure-to-Pay-Prozess (P2P)** ab — von der Rohdaten-Ingestion in Databricks bis zum
Conformance-Checking-Dashboard in Celonis.

## Worum geht es

Ein multinationaler Chemiekonzern (Realdaten: **BPI Challenge 2019**, 251.734 Cases,
1.595.923 Events, 76.349 Einkaufsbelege über 60 Konzerngesellschaften) durchläuft den
Beschaffungsprozess von der Bestellung über Wareneingang und Rechnungsprüfung bis zur
Zahlung. Ziel ist es, diesen Prozess aus SAP-artigen Rohdaten zu rekonstruieren, in
Databricks nach dem Medallion-Muster zu veredeln und in Celonis mit PQL zu analysieren:
Durchlaufzeiten, First-Time-Right-Rate, Maverick Buying, Conformance Checking und
Root-Cause-Analyse.

## Architektur

```
BPIC 2019 (CSV/XES)  ─┐
                       ├─▶  Databricks (PySpark, Medallion-Architektur)
Synthetischer SAP-ERP ─┘        Bronze → Silver → Gold
                                            │
                                            ▼
                               CSV-Export (< 1 GB, Celonis Free Plan)
                                            │
                                            ▼
                        Celonis Studio: Schneeflockenschema, PQL-Analytics,
                        Conformance Checking, Dashboards, Action Flows
```

Details siehe [`docs/architecture.md`](docs/architecture.md).

## Repository-Struktur

- `notebooks/` — modularisierte PySpark-Notebooks (Bronze → Silver → Gold)
- `pql_scripts/` — PQL-Kennzahlen, sortiert nach Durchlaufzeiten, Qualität, Conformance
- `docs/` — Architekturdokumentation, Datenmodell, Aufgabenkatalog, Projektplan
- `data/sample/` — kleine Beispiel-/Testausschnitte (keine vollständigen Rohdaten im Repo)

## Projektplan

8 Wochen à 10–15 Std. Siehe [`docs/projektplan.md`](docs/projektplan.md) für alle 8 Phasen
und [`docs/aufgabenkatalog.md`](docs/aufgabenkatalog.md) für die 20 konkreten Aufgaben.

## Status

- [ ] Phase 1: Fundierung & Datenbereitstellung
- [ ] Phase 2: Data Engineering (Silver Layer)
- [ ] Phase 3: Data Engineering (Gold Layer)
- [ ] Phase 4: Celonis Setup & Modellierung
- [ ] Phase 5: PQL Metriken & Analytics
- [ ] Phase 6: Conformance & Root Cause
- [ ] Phase 7: Dashboarding & Action Flows
- [ ] Phase 8: Dokumentation & CV-Transfer

## Datenquelle

BPI Challenge 2019 Event Log (4TU.ResearchData, CC BY 4.0). Direkter Datei-Link ohne
Login: https://data.4tu.nl/articles/_/12715853 (XES, 729 MB, MD5
`4eb909242351193a61e1c15b9c3cc814`). Umwandlung XES → CSV lokal mit
[`scripts/xes_to_csv.py`](scripts/xes_to_csv.py) (pm4py). Rohdaten liegen nicht im Repo.

## Umgebung (Free Tier, kostenneutral)

- **Databricks Free Edition** (Serverless). Unity Catalog `workspace`, Schema `default`,
  Volume `workspace.default.p2p` (`bpic2019/`, `export/`). Public DBFS `/FileStore` ist
  deaktiviert — alle Pfade laufen über das Volume.
- **Celonis Free Plan** — Datenmodellierung/PQL ausschließlich manuell im Studio
  (kein API-Zugriff im Free Plan, so gewollt). Upload-Datei: die eine CSV aus
  `/Volumes/workspace/default/p2p/export/celonis_p2p_activities/` (< 1 GB).
- Setup-Details: [`docs/setup_databricks.md`](docs/setup_databricks.md).

### Notebooks in Databricks ausführen

```
databricks workspace mkdirs /Workspace/p2p-process-intelligence
for f in notebooks/*.py; do
  databricks workspace import "/Workspace/p2p-process-intelligence/$(basename "${f%.py}")" \
    --file "$f" --language PYTHON --format SOURCE --overwrite
done
```

Reihenfolge: `00` (synthetische SAP-EKPO) → `02` (Silver) → `03` (Gold + CSV-Export);
`01` (BPIC-Bronze) sobald die CSV im Volume `bpic2019/` liegt.

Ergebnis des Testlaufs (synthetischer Pfad, 50 000 Positionen):
`bronze_sap_ekpo` 50 000 · `silver_p2p_cases` 50 000 · `gold_p2p_activities` 200 000 Zeilen ·
CSV-Export 16,8 MB.
