# Aufgabenkatalog (20 Aufgaben)

## Block A: Data Engineering in Databricks (PySpark)

1. **Daten-Ingestion** — BPIC-2019-Rohdaten ins Databricks File System laden, als partitionierte Delta-Tabelle `bronze_bpic_2019` persistieren
2. **Typkonvertierung** — Schematest durchführen; Beträge in `DecimalType(10,2)`, Belegdaten in standardisierte Spark-Timestamps konvertieren
3. **Primärschlüssel-Generierung** — granularer Schlüssel auf Positionsbasis: `CASE_KEY = EBELN || '-' || EBELP`
4. **Storno-Filterung** — gegenläufige Materialbelege (Bewegungsarten 101 Wareneingang / 102 Storno) identifizieren, ausgeglichene Buchungspaare eliminieren
5. **Änderungsbeleg-Rekonstruktion** — diskrete Events für nachträgliche Feldänderungen (Change Price, Change Quantity) aus Belegkopf-/Positionsversionen generieren
6. **User-Klassifizierung** — Attribut `USER_TYPE` (System / Batch Job / Manual) aus Namensmustern und Buchungscodes ableiten
7. **Event-Log-Synthese** — alle Aktivitäten zu einem normalisierten DataFrame mit identischer Schemastruktur vereinigen
8. **Deterministische Sortierung** — lückenlose Sequenznummer `SORTING_FLAG` via `row_number().over(Window.partitionBy("CASE_KEY").orderBy("EVENT_TIME"))`
9. **Attribut-Aggregation** — separate `gold_p2p_case_table` mit statischen Dimensionswerten (Lieferant, Warengruppe, Gesamtnettowert) aufbauen
10. **Speicheroptimierung** — Zielvolumen berechnen; `.coalesce(1)` und komprimierter CSV-Export für Celonis-Upload unter 1 GB

## Block B: Process Mining und Dashboarding in Celonis

11. **Datenmodellierung** — CSV-Dateien in Celonis Data Integration hochladen; Tabellenbeziehung Case- zu Activity-Tabelle konfigurieren
12. **Explorative Prozessanalyse** — Top-5-Prozessvarianten im Process Explorer analysieren; prozentualen Fallanteil dokumentieren
13. **Durchlaufzeit-KPIs** — mittlere Zykluszeit vom Belegstart bis Belegabschluss via `CALC_THROUGHPUT` + `REMAP_TIMESTAMPS`
14. **Engpassanalyse** — Transition mit längster durchschnittlicher Wartezeit identifizieren; im Kanten-KPI-Modus visualisieren
15. **First-Time-Right-KPI** — PQL-Kennzahl für FTR-Rate mit `PU_COUNT` auf Änderungsaktivitäten formulieren
16. **Maverick-Buying-Erkennung** — PQL-Logikfilter mit `MATCH_ACTIVITIES`, der Fälle markiert, in denen Rechnung vor Bestellung verbucht wurde
17. **Conformance Checker Einrichtung** — Soll-Pfad im visuellen BPMN-Editor modellieren; Prozessverletzungen bei falschen Buchungsfolgen analysieren
18. **Root Cause Dashboarding** — Komponenten-Widget zur automatisierten Ursachenanalyse verspäteter Rechnungsprüfungen konfigurieren
19. **Working-Capital-Berechnung** — Kennzahl zur Quantifizierung von Skontoverlusten infolge Zahlsperren bei abweichendem 3-Wege-Matching
20. **Action Flow Modellierung** — automatisierter Benachrichtigungsfluss im Celonis Studio, der Einkäufer über anstehende Skontofristen bei blockierten Rechnungen informiert

## Referenz-PQL-Kennzahlen

Siehe `pql_scripts/` für lauffähige Vorlagen zu Durchlaufzeit, FTR, Maverick Buying und
Automatisierungsgrad — direkt aus der Projektkonzeption übernommen.
