# Conformance Checking

Referenz-Sollpfad (im Celonis BPMN-Editor zu modellieren):

```
Create Purchase Order Item -> Record Goods Receipt -> Record Invoice Receipt -> Clear Invoice
```

Abweichungskategorien:

- **Unerwünschte Aktivitäten** — wiederholte Mengenanpassungen (Hinweis auf unzuverlässige
  Lieferantenabsprachen oder Bedarfsänderungen)
- **Reihenfolgeverletzungen** — Rechnungseingang vor Wareneingang (blockiert automatisiertes
  3-Wege-Matching und Zahlungsfreigabe)
- **Statistische Treiber** — Root Cause Analysis auf Kombinationen aus Materialgruppen und
  Lieferanten, die überproportional häufig zu Abweichungen führen
