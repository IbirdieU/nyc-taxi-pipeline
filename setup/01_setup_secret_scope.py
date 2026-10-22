# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # NYC-8: Secret scope for the Azure SQL connection
# MAGIC
# MAGIC Stores the Azure SQL connection as one JSON secret: `nyc-taxi` / `azure-sql`.
# MAGIC
# MAGIC **How to run**
# MAGIC 1. Run the widgets cell, fill in `user` and `password` in the widget bar.
# MAGIC 2. Run the remaining cells.
# MAGIC 3. The last cell removes the widgets so the password does not stay in the notebook UI.
# MAGIC
# MAGIC Widget values are not saved in the source file, so nothing secret is committed to git.
# MAGIC Never type the password into a code cell.

# COMMAND ----------

dbutils.widgets.text("host", "sqlserver-nyctaxi-dev.database.windows.net")
dbutils.widgets.text("port", "1433")
dbutils.widgets.text("database", "NYCTaxiDB")
dbutils.widgets.text("user", "")
dbutils.widgets.text("password", "")

# COMMAND ----------

import json
from databricks.sdk import WorkspaceClient

SCOPE = "nyc-taxi"
KEY = "azure-sql"

conn = {k: dbutils.widgets.get(k) for k in ["host", "port", "database", "user", "password"]}
missing = [k for k, v in conn.items() if not v]
if missing:
    raise ValueError(f"Fill in the widgets first: {missing}")

w = WorkspaceClient()

if SCOPE not in [s.name for s in w.secrets.list_scopes()]:
    w.secrets.create_scope(scope=SCOPE)
    print(f"Created scope '{SCOPE}'")
else:
    print(f"Scope '{SCOPE}' already exists")

w.secrets.put_secret(scope=SCOPE, key=KEY, string_value=json.dumps(conn))
print(f"Stored secret '{SCOPE}/{KEY}'")

# COMMAND ----------

# Verify without printing the password
stored = json.loads(dbutils.secrets.get(SCOPE, KEY))
print("Keys:", sorted(stored.keys()))
print("Host:", stored["host"], "| Database:", stored["database"], "| User:", stored["user"])
assert set(stored) == {"host", "port", "database", "user", "password"}
print("Secret check PASSED")

# COMMAND ----------

# Remove widgets so the password is not left in the notebook UI
dbutils.widgets.removeAll()