# Setup: Databricks Free Edition (Serverless, kostenneutral)

Es werden ausschließlich das kostenlose Serverless-Kontingent und CLI/PAT-Zugriff
genutzt. Keine kostenpflichtigen Ressourcen, keine hinterlegte Zahlungsmethode.

## 1. CLI + Auth

```
brew install gh
# Databricks-CLI als vorkompiliertes Binary (Homebrew-Formula braucht aktuelle CLTs):
#   https://github.com/databricks/cli/releases  ->  databricks_cli_<ver>_darwin_arm64.zip
databricks configure --token --host https://<workspace>.cloud.databricks.com
#   Token: Settings -> Developer -> Access tokens -> Manage -> Generate new token
#   (All APIs, 90 Tage). Landet in ~/.databrickscfg (chmod 600), nicht im Repo.
databricks current-user me      # Verbindung testen
```

## 2. Unity Catalog / Volume

Free Edition: Catalog `workspace`, Schema `default`. Public DBFS `/FileStore` ist
**deaktiviert** — Dateien laufen über ein UC-Volume.

```
databricks volumes create workspace default p2p MANAGED
databricks fs mkdir dbfs:/Volumes/workspace/default/p2p/bpic2019
databricks fs mkdir dbfs:/Volumes/workspace/default/p2p/export
```

## 3. Notebooks importieren + Pipeline ausführen

```
databricks workspace mkdirs /Workspace/p2p-process-intelligence
for f in notebooks/*.py; do
  databricks workspace import "/Workspace/p2p-process-intelligence/$(basename "${f%.py}")" \
    --file "$f" --language PYTHON --format SOURCE --overwrite
done
```

Zuerst die CSV ins Volume legen (Konvertierung: `scripts/xes_to_csv.py`):

```
databricks fs cp data/BPI_Challenge_2019.csv \
  dbfs:/Volumes/workspace/default/p2p/bpic2019/BPI_Challenge_2019.csv --overwrite
```

Danach die Notebooks `01`, `02`, `03` nacheinander ausführen.

## 4. CSV-Export für Celonis herunterladen

```
databricks fs ls dbfs:/Volumes/workspace/default/p2p/gold_export/activities
databricks fs cp \
  dbfs:/Volumes/workspace/default/p2p/gold_export/activities/part-00000-*.csv \
  celonis_gold_export/activities.csv
```

Ebenso `gold_export/cases`. Beide CSVs manuell in **Celonis Data Integration** hochladen (Free Plan, < 1 GB).

## Stolperfallen in Databricks Free Edition

| Problem | Lösung |
|---|---|
| Ohne `# COMMAND ----------` landet der Code in der `%md`-Zelle und läuft nie, der Job meldet trotzdem `SUCCESS` | Zell-Trenner setzen |
| Eigenes `SparkSession.builder…getOrCreate()` erzeugt auf Serverless eine losgelöste Session | injizierten `spark` nutzen |
| `/FileStore` ist deaktiviert | Unity-Catalog-Volume verwenden |
