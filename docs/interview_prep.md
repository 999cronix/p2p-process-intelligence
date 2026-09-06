# Senior-Interview-Vorbereitung: Typische Fachfragen

## Wie verarbeitet die Celonis PQL Engine Joins im Vergleich zu relationalen Datenbanksystemen?

Standard-SQL wertet Abfragen zeilenbasiert über explizite `JOIN ... ON` aus, was bei
1:n- oder n:m-Beziehungen ohne Unterabfragen schnell zu kartesischen Produkten oder
Zeilenvervielfachungen führt. Die PQL Engine evaluiert Abfragen dagegen nativ auf einem
vordefinierten Schneeflockenschema — Joins werden implizit entlang der Primär-/
Fremdschlüsselpfade aufgelöst. Über Pull-Up-Funktionen (`PU_COUNT`, `PU_SUM`, …) werden
Werte von der n-Seite (Aktivitätstabelle) deterministisch auf die 1-Seite (Falltabelle)
aggregiert, ohne dass eine Zeilenvervielfachung auf Fallebene entsteht.

## Warum reicht ein sekundengenauer Zeitstempel oft nicht für eine eindeutige Prozessrekonstruktion?

Automatisierte ERP-Prozesse (z. B. Batch-Jobs zur Rechnungsbuchung) schreiben häufig
mehrere Statuswechsel innerhalb derselben Sekunde. Bei identischen Zeitstempeln ist die
Reihenfolge mathematisch undefiniert. Ohne deterministische Sortierspalte (`SORTING_FLAG`,
z. B. über Belegpositionsnummern, Änderungsbelegnummern CDPOS oder logische
Vorrangregeln) variiert die erkannte Trace-Variante bei jedem Neuladen der In-Memory-
Engine — das führt zu falschen Variantenmultiplikationen und fehlerhaften Conformance-
Warnungen.

## Wie transformiert sich diese Free-Tier-Architektur in einer produktiven Enterprise-Landschaft?

In der Produktion entfällt der manuelle CSV-Transfer. Databricks ist der zentrale Data-
Lakehouse-Layer mit kontinuierlicher Einlesung über Streaming Tables / Auto Loader.
Der Datenaustausch mit Celonis läuft über **Delta Sharing** — Celonis greift direkt und
ohne Datenkopie auf die Delta-Tabellen im Cloud Object Storage zu. Bei sehr großen
Datenvolumina (Multi-Terabyte) ersetzt **Object-Centric Process Mining (OCPM)** das
klassische 1-Event-Log-Modell, um n:m-Beziehungen zwischen mehreren Objekten (z. B.
mehrere Lieferungen zu einer Bestellung, geteilte Rechnungen) nativ und ohne
Aktivitäts-Duplizierung abzubilden.

## CV-Formulierung (Referenztext)

**End-to-End Procure-to-Pay Process Intelligence Solution (Databricks & Celonis)**

- Konzeption und Realisierung einer skalierbaren Data-Engineering- und Process-Mining-
  Pipeline basierend auf 1,59 Mio. Transaktionsdatensätzen (BPIC 2019 Benchmark)
- Aufbau einer PySpark-basierten Medallion-Architektur in Databricks: Harmonisierung von
  SAP-ERP-Belegflüssen, Behebung von Zeitstempel-Anomalien, Extraktion des kanonischen
  Event-Logs
- Modellierung des Sternschemas in Celonis; Entwicklung komplexer PQL-Kennzahlen
  (First-Time-Right, Maverick Buying, Durchlaufzeiten) via Pull-Up-Funktionen und
  Prozessoperatoren
- Durchführung von Conformance Checking und Root-Cause-Analysen: Identifikation
  kritischer Durchlaufzeit-Treiber und Quantifizierung eines Working-Capital-
  Optimierungspotenzials
