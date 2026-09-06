# Architektur & Schnittstellendesign

## Free-Tier-Mapping gegenüber Enterprise-Produktion

| Architekturkomponente | Celonis Enterprise Produktion | Praxisprojekt (Free-Tier) |
|---|---|---|
| Compute Engine | Multi-Node Databricks Enterprise Cluster / Databricks SQL Warehouses | Databricks Free Edition (Serverless Compute, quota-basiert) |
| Speicherschicht | Cloud Data Lake (ADLS Gen2, AWS S3), Unity Catalog | Databricks File System (DBFS) / Workspace File Storage |
| Datenschnittstelle | Open Delta Sharing (Zero-Copy) oder Enterprise Direct Extractor | Parquet-to-CSV Export aus Gold Layer & Ingestion via Celonis File Upload |
| Datenkontingent | Lizenziertes Analytics Processing Capacity (APC), z. B. > 100 GB | 1 GB Obergrenze für hochgeladenes Gesamtvolumen |
| Prozessarchitektur | Multi-Event-Log / Object-Centric Process Mining (OCPM) | Klassisches Stern-/Schneeflockenschema (Case-, Activity-, Stammdatentabellen) |

Die operative Brücke im Laborumfeld: PySpark transformiert die relationalen
Datenbestände bis zum finalen Event-Log-Schema, komprimiert dieses auf CSV und lädt es
über Celonis Data Integration — unter strikter Wahrung der 1-GB-Grenze.

## Medallion-Architektur (Databricks)

| Schicht | Aufgabenbereich | Tabellen | Ziel |
|---|---|---|---|
| **Bronze** | Unverändertes Einlesen heterogener Quellformate | `bronze_sap_ekpo`, `bronze_bpic_2019` | Rohdatenabgleich, vollständige Revisionssicherheit |
| **Silver** | Bereinigung, Deduplizierung, Parsing | `silver_p2p_cases`, `silver_p2p_events_raw` | Stornobereinigung, ISO-8601-Timestamps, Primärschlüsselintegrität |
| **Gold** | Modellierung des Process-Mining-Schemas | `gold_p2p_activity_table`, `gold_p2p_case_table` | Kanonisches Event-Log: `CASE_KEY`, `ACTIVITY_EN`, `EVENT_TIME`, `SORTING_FLAG` |

Wichtige Regel: Case ID wird auf **Positionsbasis** definiert (`CASE_KEY = EBELN-EBELP`),
da unterschiedliche Positionen desselben Belegkopfs abweichende Liefer- und
Rechnungszeitpunkte haben können.

## Datenmodell in Celonis (Schneeflockenschema)

| Tabelle | PK | FK | Kardinalität | Kernattribute |
|---|---|---|---|---|
| `_CEL_P2P_CASES` | `CASE_KEY` | — | Master-Tabelle (1) | `NETPR`, `BUKRS`, `BSART`, `LIFNR`, `MATKL` |
| `_CEL_P2P_ACTIVITIES` | Auto-ID | `CASE_KEY` | Detail-Tabelle (n) | `ACTIVITY_EN`, `EVENT_TIME`, `USER_TYPE`, `SORTING_FLAG` |
| `LFA1_VENDORS` | `LIFNR` | — | Dimensionstabelle (1) an Cases (n) | `NAME1`, `LAND1`, `ORT01`, `ZTERM` |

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
Conformance-Warnungen führen. Lösung: `row_number()` über
`Window.partitionBy("CASE_KEY").orderBy("EVENT_TIME")`.
