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

Pipeline als Serverless-Job (Reihenfolge 00 -> 02 -> 03):

```
databricks jobs submit --json '{
  "run_name": "p2p_pipeline",
  "tasks": [
    {"task_key":"gen00","notebook_task":{"notebook_path":"/Workspace/p2p-process-intelligence/00_synthetic_sap_generator"}},
    {"task_key":"silver02","depends_on":[{"task_key":"gen00"}],"notebook_task":{"notebook_path":"/Workspace/p2p-process-intelligence/02_cleaning_silver"}},
    {"task_key":"gold03","depends_on":[{"task_key":"silver02"}],"notebook_task":{"notebook_path":"/Workspace/p2p-process-intelligence/03_transformation_gold"}}
  ]
}'
```

Notebook `01` (BPIC-Bronze) separat, sobald `BPI_Challenge_2019.csv` im Volume liegt:

```
databricks fs cp data/BPI_Challenge_2019.csv \
  dbfs:/Volumes/workspace/default/p2p/bpic2019/BPI_Challenge_2019.csv --overwrite
```

## 4. CSV-Export für Celonis herunterladen

```
databricks fs ls dbfs:/Volumes/workspace/default/p2p/export/celonis_p2p_activities
databricks fs cp \
  dbfs:/Volumes/workspace/default/p2p/export/celonis_p2p_activities/part-00000-*.csv \
  celonis_export/celonis_p2p_activities.csv
```

Diese CSV manuell in **Celonis Data Integration** hochladen (Free Plan, < 1 GB).

## Anpassungen an den Skeleton-Notebooks (Free Edition Serverless)

Ohne diese Änderungen melden die Notebook-Jobs zwar `SUCCESS`, schreiben aber nichts
Persistentes:

| Problem | Fix |
|---|---|
| Kein `# COMMAND ----------`-Trenner → gesamter Python-Code landet in der `%md`-Zelle und wird nie ausgeführt | Zell-Trenner nach dem Markdown-Block eingefügt |
| `spark = SparkSession.builder…getOrCreate()` erzeugt auf Serverless eine losgelöste Session (Writes gehen verloren) | Zeile entfernt, injizierten `spark` nutzen |
| `date_add(…, floor(rand()*180))` → Typfehler (BIGINT statt INT) unter ANSI | `cast(floor(…) as int)` |
| `/FileStore/...` deaktiviert | Pfade auf `/Volumes/workspace/default/p2p/...` |
| Unqualifizierte Tabellennamen | `workspace.default.<tabelle>` + `USE CATALOG/SCHEMA` |
| `display(...)` in Job-Kontext | `print(...)` + `dbutils.notebook.exit(<json>)` als Task-Output |
