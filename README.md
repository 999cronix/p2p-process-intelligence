# End-to-End Process Intelligence: Procure-to-Pay mit Databricks & Celonis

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

BPI Challenge 2019 Event Log, verfügbar über das 4TU.Centre for Research Data /
IEEE Task Force on Process Mining.
