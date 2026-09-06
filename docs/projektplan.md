# Phasenbasierter 8-Wochen-Projektplan (10–15 Std./Woche, ca. 100 Std. gesamt)

| Phase | Woche | Themenschwerpunkte | Meilensteine / Deliverables |
|---|---|---|---|
| **1. Fundierung & Datenbereitstellung** | 1 | Databricks-Workspace bereitstellen; BPIC-2019-Datensatz herunterladen; Einarbeitung SAP P2P-Datenstrukturen (EKKO, EKPO, BKPF) | Lauffähiges Bronze-Delta-Tabellenschema; dokumentiertes Quellschema |
| **2. Data Engineering (Silver Layer)** | 2 | Datumsbereinigung; Filtern fehlerhafter Datensätze; Mengendivergenzen behandeln; zusammengesetzter Case-Key (EBELN-EBELP) | Bereinigte Silver-Delta-Tabellen mit konsistenter Beleglogik; Filterkriterien dokumentiert |
| **3. Data Engineering (Gold Layer)** | 3 | Vertikale Konsolidierung der Events; `SORTING_FLAG` via Window-Funktion; Metadaten-Anreicherung (`USER_TYPE`); CSV-Export-Skript | Validierte Gold-Aktivitätstabelle; CSV-Dateien unter 1-GB-Limit |
| **4. Celonis Setup & Modellierung** | 4 | Celonis Free Plan einrichten; CSV-Ingestion via Data Integration; Schneeflockenschema definieren | Geladenes Prozessdatenmodell; erste Prozessgraph-Generierung im Process Explorer |
| **5. PQL Metriken & Analytics** | 5 | Zykluszeiten via `CALC_THROUGHPUT`; FTR & Rework via `PU_COUNT`; Sequenzprüfungen via `MATCH_ACTIVITIES` | Vollständige KPI-Bibliothek im Celonis Studio; Validierungstabelle |
| **6. Conformance & Root Cause** | 6 | BPMN-Referenzprozess im Conformance Checker; Hauptvarianten identifizieren; statistische Treiberanalyse | Conformance-Matrix mit Schweregradbewertung; Root-Cause-Bericht |
| **7. Dashboarding & Action Flows** | 7 | Management-Cockpits im Celonis Studio; dynamische Filter; beispielhafter Action Flow | Interaktives Executive Dashboard; automatisierter Skontoverlust-Alert |
| **8. Dokumentation & CV-Transfer** | 8 | Code-Bereinigung im GitHub-Repo; Executive Summary Whitepaper; Interview-Vorbereitung | Veröffentlichtes GitHub-Portfolio; strukturierter Projektbeschrieb für den Lebenslauf |
