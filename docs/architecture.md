# Architektur & Schnittstellendesign

## Free-Tier-Mapping gegenüber Enterprise-Produktion

| Architekturkomponente | Celonis Enterprise Produktion | Praxisprojekt (Free-Tier) |
|---|---|---|
| Compute Engine | Multi-Node Databricks Enterprise Cluster / Databricks SQL Warehouses | Databricks Free Edition (Serverless Compute, quota-basiert) |
| Speicherschicht | Cloud Data Lake (ADLS Gen2, AWS S3), Unity Catalog | Unity Catalog Volume |
| Datenschnittstelle | Open Delta Sharing (Zero-Copy) oder Enterprise Direct Extractor | CSV-Export aus Gold Layer & Ingestion via Celonis File Upload |
| Datenkontingent | Lizenziertes Analytics Processing Capacity (APC), z. B. > 100 GB | 1 GB Obergrenze für hochgeladenes Gesamtvolumen |
| Prozessarchitektur | Multi-Event-Log / Object-Centric Process Mining (OCPM) | Klassisches Stern-/Schneeflockenschema (Case-, Activity-, Stammdatentabellen) |

Die operative Brücke im Laborumfeld: PySpark transformiert die relationalen
Datenbestände bis zum finalen Event-Log-Schema, komprimiert dieses auf CSV und lädt es
über Celonis Data Integration — unter strikter Wahrung der 1-GB-Grenze.

## Medallion-Architektur (Databricks)

| Schicht | Aufgabenbereich | Tabellen | Ziel |
|---|---|---|---|
| **Bronze** | Unverändertes Einlesen | `bronze_bpic_2019` | Rohdatenabgleich, Nachvollziehbarkeit |
| **Silver** | Typen, Deduplizierung, Zeitraumfilter | `silver_bpic_2019` | Saubere Events mit echten Zeitstempeln |
| **Gold** | Process-Mining-Schema | `gold_bpic_activities`, `gold_bpic_cases` | Event-Log: `CASE_KEY`, `ACTIVITY_EN`, `EVENT_TIME`, `SORTING_FLAG` |

Die Case-ID liegt auf **Positionsebene** (`case_concept_name` = Einkaufsbeleg und Position),
weil Positionen desselben Belegs unterschiedliche Liefer- und Rechnungszeitpunkte haben.

## Datenmodell in Celonis

| Tabelle | Schlüssel | Kardinalität | Kernattribute |
|---|---|---|---|
| Cases | `CASE_KEY` | 1 | `VENDOR`, `COMPANY`, `DOCUMENT_TYPE`, `SPEND_AREA` |
| Activities | `CASE_KEY` | n | `ACTIVITY_EN`, `EVENT_TIME`, `SORTING_FLAG`, `user` |

## Die vier P2P-Kontrollflusspfade im BPIC-2019-Datensatz

1. **Standard 3-Wege-Abgleich** — Rechnung nach Wareneingang (konformer Ablauf)
2. **Invertierter 3-Wege-Abgleich** — Rechnung vor Wareneingang, mit Zahlsperre bis Wareneingang gebucht ist
3. **2-Wege-Abgleich** — Rechnungsfreigabe direkt gegen Bestelldaten (z. B. Dienstleistungen)
4. **Konsignationsfluss** — Warenentnahme ohne klassischen Rechnungsbeleg

## Produktions-Zielbild (Delta Sharing)

In einer produktiven Enterprise-Landschaft entfällt der manuelle CSV-Transfer. Databricks
ist der zentrale Data-Lakehouse-Layer (Streaming Tables / Auto Loader), Celonis liest via
**Delta Sharing** direkt und ohne Datenkopie auf die Delta-Tabellen zu. Bei sehr großen
Datenvolumina wird das 1-Event-Log-Modell durch **Object-Centric Process Mining (OCPM)**
ersetzt, um n:m-Beziehungen zwischen mehreren Objekten (z. B. mehrere Lieferungen zu einer
Bestellung, geteilte Rechnungen) nativ abzubilden.

## Warum ein deterministischer SORTING_FLAG nötig ist

Automatisierte ERP-Prozesse (z. B. Batch-Jobs) schreiben häufig mehrere Statuswechsel
innerhalb derselben Sekunde. Ohne deterministische Sortierspalte ist die Reihenfolge
mathematisch undefiniert — die erkannte Trace-Variante würde bei jedem Neuladen der
In-Memory-Engine variieren und zu falschen Variantenmultiplikationen sowie fehlerhaften
Conformance-Warnungen führen. Lösung: `row_number()` je Case,
sortiert nach Zeitstempel und bei Gleichstand nach Aktivitätsname.
