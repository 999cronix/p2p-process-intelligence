# Process Intelligence für Procure-to-Pay mit Databricks und Celonis

Der Einkaufsprozess eines niederländischen Farben- und Lackkonzerns, rekonstruiert aus
echten Ereignisdaten (**BPI Challenge 2019**), in Databricks aufbereitet und in Celonis
mit PQL analysiert. Lernprojekt mit den kostenlosen Editionen beider Plattformen.

## Pipeline

```
BPIC 2019 (XES) → CSV → Bronze → Silver → Gold → CSV → Celonis (PQL, Dashboard)
```

| Schicht | Inhalt | Zeilen |
|---|---|---|
| Bronze | Rohdaten unverändert, plus Herkunfts-Metadaten | 1.595.923 Events |
| Silver | typisiert, dedupliziert, Zeitraum 2018–2020 | 1.414.692 Events |
| Gold | Event-Log und Case-Tabelle | 1.414.692 Events, 251.734 Cases |

Von Bronze zu Silver fallen 181.231 Zeilen weg: 180.913 Duplikate (gleicher Case, gleiche
Aktivität, gleicher Zeitstempel) und 318 Events außerhalb des Zeitraums.

## Ergebnisse

Nachgerechnet auf dem bereinigten Event-Log mit [`scripts/kpis.py`](scripts/kpis.py)
(42 Aktivitäten, Case = Bestellposition):

| Kennzahl | Wert | Bedeutung |
|---|---|---|
| Durchlaufzeit | Ø 69,5 Tage, Median 64,0 | erstes bis letztes Event |
| Lieferzeit | Ø 15,5 Tage | Bestellung bis erster Wareneingang |
| First Time Right | 84,1 % | keine Preis-/Mengenänderung, kein Set Payment Block, keine Stornierung, keine Löschung |
| Conformance | 57,0 % | beginnt mit Bestellung, dann Wareneingang, Rechnung, endet mit Zahlung |
| Zahlsperre aufgehoben | 22,2 % | Cases mit `Remove Payment Block` |
| Maverick Buying | 1,4 % | Lieferantenrechnung vor der Bestellung |
| Endet bei Bestellung | 1,8 % | keine Folgeaktivität nach der Bestellposition |

Lesehilfe:

- Das Celonis-Dashboard entstand auf dem noch nicht deduplizierten Export und weicht
  deshalb leicht ab (z. B. Durchlaufzeit 72,4 Tage, Maverick Buying 1,47 %).
- Die Conformance-Rate legt einen Sollpfad an alle Cases an. 2-Wege-Abgleich und
  Konsignation haben andere Abläufe und zählen hier zu Unrecht als Abweichung.

## Repository

- `notebooks/` – PySpark-Notebooks Bronze, Silver, Gold
- `pql_scripts/` – PQL-Formeln der Dashboard-Kennzahlen
- `scripts/` – XES-nach-CSV-Konvertierung und KPI-Nachrechnung
- `docs/` – [Architektur](docs/architecture.md), [Databricks-Setup](docs/setup_databricks.md),
  [Aufgabenkatalog](docs/aufgabenkatalog.md), [Projektplan](docs/projektplan.md)

Die Notebooks `02` und `03` sind nach dem Projekt-Lerntagebuch neu in das Repository
geschrieben worden und in dieser Fassung noch nicht in Databricks ausgeführt. Die
Zeilenzahlen oben stammen aus den ursprünglichen Läufen; `scripts/kpis.py` kommt mit
derselben Bereinigungsregel auf dieselben 1.414.692 Events.

## Stand

- [x] Databricks: Bronze, Silver, Gold und CSV-Export
- [x] Celonis: Datenmodell, Process und Variant Explorer, KPI-Dashboard
- [ ] Segmentierung nach Abgleichsarten (2-Wege, 3-Wege, Konsignation)
- [ ] Conformance Checking je Segment
- [ ] Root-Cause-Analyse nach Lieferant, Warengruppe und Gesellschaft
- [ ] Action Flows

## Datenquelle

BPI Challenge 2019 Event Log, [4TU.ResearchData](https://data.4tu.nl/articles/_/12715853),
CC BY 4.0. Rohdaten liegen nicht im Repository.
