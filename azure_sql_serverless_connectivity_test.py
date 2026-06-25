# Databricks notebook source
# MAGIC %md
# MAGIC # Azure SQL Connectivity Test (Serverless + Lakehouse Federation)
# MAGIC
# MAGIC Quick notebook to test reaching an Azure SQL DB from **serverless** compute through the NCC private endpoint, using **Lakehouse Federation** (the Databricks-native way to query/import without moving data first).
# MAGIC
# MAGIC **Run this on serverless** in the workspace whose NCC has the `sqlServer` private endpoint rule.
# MAGIC
# MAGIC Quick checklist before running (account console > Security > Network connectivity configurations):
# MAGIC - The `sqlServer` private endpoint rule shows **ESTABLISHED**.
# MAGIC - This workspace is listed under the NCC's **"Used in"** tab.
# MAGIC - If you added the rule recently, **restart this serverless resource** so it picks up the new private DNS (usually live within ~10 min, up to 24h to fully propagate).
# MAGIC
# MAGIC The cells go up the stack: **DNS -> TCP -> create connection -> query**. Wherever it breaks tells you which layer to look at.
# MAGIC
# MAGIC > Note on the driver: don't use `spark.read.format("jdbc")` with a manual SQL Server driver here. Serverless notebooks don't allow custom JAR libraries. Lakehouse Federation (below) and the built-in `spark.read.format("sqlserver")` connector are the supported ways to read SQL Server on serverless.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Config
# MAGIC
# MAGIC Fill these in via the widgets. Credentials come from a Databricks **secret scope** if you set one (recommended); otherwise from the plaintext password widget (fine for a one-off test).

# COMMAND ----------

dbutils.widgets.text("sql_host", "your-server.database.windows.net", "1. SQL host")
dbutils.widgets.text("sql_port", "1433", "2. Port")
dbutils.widgets.text("database", "", "3. Database name")
dbutils.widgets.text("sql_user", "", "4. SQL username")
dbutils.widgets.text("secret_scope", "", "5. Secret scope (optional)")
dbutils.widgets.text("password_secret_key", "", "6. Password secret key (if scope set)")
dbutils.widgets.text("password_value", "", "7. Password (only if no scope)")
dbutils.widgets.text("connection_name", "test_azuresql_conn", "8. UC connection name")
dbutils.widgets.text("catalog_name", "test_azuresql_cat", "9. Foreign catalog name")

host = dbutils.widgets.get("sql_host").strip()
port = dbutils.widgets.get("sql_port").strip() or "1433"
database = dbutils.widgets.get("database").strip()
sql_user = dbutils.widgets.get("sql_user").strip()
scope = dbutils.widgets.get("secret_scope").strip()
pw_key = dbutils.widgets.get("password_secret_key").strip()
connection_name = dbutils.widgets.get("connection_name").strip()
catalog_name = dbutils.widgets.get("catalog_name").strip()

assert host and database and sql_user, "Set host, database, and username in the widgets first."

print(f"Host:       {host}")
print(f"Port:       {port}")
print(f"Database:   {database}")
print(f"User:       {sql_user}")
print(f"Creds:      {'secret scope ' + repr(scope) if scope else 'plaintext widget'}")
print(f"Connection: {connection_name}")
print(f"Catalog:    {catalog_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. DNS resolution (quick lower-level check)
# MAGIC
# MAGIC This is the layer that throws **"Temporary failure in name resolution"**. With the private endpoint live, the host should resolve to a **private** IP (10.x / 172.16-31.x / 192.168.x). A public IP means traffic isn't going via the private endpoint.
# MAGIC
# MAGIC *(Best-effort check from the notebook's Python process. The real path is the Federation test in step 3, so don't sweat this one if it behaves oddly, treat it as a hint.)*

# COMMAND ----------

import socket
import ipaddress

try:
    infos = socket.getaddrinfo(host, int(port), proto=socket.IPPROTO_TCP)
    ips = sorted({info[4][0] for info in infos})
    print(f"✅ DNS resolved {host} -> {ips}\n")
    for ip in ips:
        is_priv = ipaddress.ip_address(ip).is_private
        print(f"   {ip}  ->  {'private (private endpoint path OK)' if is_priv else 'PUBLIC (not via private endpoint)'}")
except socket.gaierror as e:
    print(f"❌ DNS resolution FAILED: {e}\n")
    print("This is the 'Temporary failure in name resolution' error. Checklist:")
    print("  - sqlServer private endpoint rule is ESTABLISHED in the NCC")
    print("  - this workspace is in the NCC's 'Used in' list")
    print("  - RESTART this serverless resource (it won't pick up new DNS until restart)")
    print("  - give the rule time to propagate (usually ~10 min, up to 24h)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. TCP connectivity on the SQL port (quick lower-level check)
# MAGIC
# MAGIC If DNS resolved but this fails, it's connectivity (endpoint approval, firewall, or Azure SQL connection policy), not naming.

# COMMAND ----------

import socket

try:
    with socket.create_connection((host, int(port)), timeout=15) as s:
        print(f"✅ TCP connect to {host}:{port} OK  (remote {s.getpeername()})")
except Exception as e:
    print(f"❌ TCP connect to {host}:{port} failed: {e}")
    print("If DNS was fine but this times out, check the private endpoint is approved/ESTABLISHED,")
    print("and consider Azure SQL connection policy = Proxy (all traffic on 1433).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Create the Unity Catalog connection (the real test)
# MAGIC
# MAGIC This is the actual serverless -> Azure SQL path. Creating the connection validates host/port/credentials over the private endpoint. If your "Temporary failure in name resolution" came from setting up a connection in the UI, this reproduces it.
# MAGIC
# MAGIC Needs the `CREATE CONNECTION` privilege on the metastore (workspace admins have it by default).

# COMMAND ----------

# Build the OPTIONS clause. Prefer secrets; fall back to plaintext.
if scope and pw_key:
    # username is passed as a literal; password is pulled from the secret scope by Databricks
    options_sql = (
        f"host '{host}', port '{port}', "
        f"user '{sql_user}', "
        f"password secret ('{scope}', '{pw_key}')"
    )
    print(f"Using password from secret scope '{scope}'.")
else:
    password_value = dbutils.widgets.get("password_value")
    assert password_value, "No secret scope set, so fill in the plaintext password widget."
    options_sql = (
        f"host '{host}', port '{port}', "
        f"user '{sql_user}', "
        f"password '{password_value}'"
    )
    print("Using plaintext password from the widget (consider a secret scope for real use).")

create_conn_sql = f"""
CREATE CONNECTION IF NOT EXISTS {connection_name} TYPE sqlserver
OPTIONS ({options_sql})
"""

try:
    spark.sql(create_conn_sql)
    print(f"✅ Connection '{connection_name}' created (or already existed).")
except Exception as e:
    print(f"❌ Creating the connection failed:\n{e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Create a foreign catalog mirroring the database

# COMMAND ----------

try:
    spark.sql(
        f"CREATE FOREIGN CATALOG IF NOT EXISTS {catalog_name} "
        f"USING CONNECTION {connection_name} OPTIONS (database '{database}')"
    )
    print(f"✅ Foreign catalog '{catalog_name}' created.")
except Exception as e:
    print(f"❌ Creating the foreign catalog failed:\n{e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Query it
# MAGIC
# MAGIC Lists schemas, then shows tables in the first non-system schema. If this returns rows, serverless is reaching Azure SQL end to end. 🎉

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {catalog_name}"))

# COMMAND ----------

# Peek at tables in a schema (default to dbo; change if your data lives elsewhere).
# Uses information_schema so it works cleanly with a 3-part catalog reference.
schema_to_check = "dbo"
try:
    display(spark.sql(
        f"SELECT table_schema, table_name FROM {catalog_name}.information_schema.tables "
        f"WHERE table_schema = '{schema_to_check}' ORDER BY table_name"
    ))
except Exception as e:
    print(f"Couldn't list tables in {catalog_name}.{schema_to_check}: {e}")
    print("Try another schema from the SHOW SCHEMAS output above.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. (Optional) Clean up the test objects
# MAGIC
# MAGIC Drops what this notebook created so you don't leave a stray connection/catalog around. Uncomment to run.

# COMMAND ----------

# spark.sql(f"DROP CATALOG IF EXISTS {catalog_name} CASCADE")
# spark.sql(f"DROP CONNECTION IF EXISTS {connection_name}")
# print("Cleaned up test connection and catalog.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## How to read the results
# MAGIC
# MAGIC | Where it breaks | What it means | Next step |
# MAGIC |---|---|---|
# MAGIC | **Step 1 (DNS)** fails | Serverless can't resolve the host yet | Confirm the `sqlServer` rule is ESTABLISHED + NCC attached, then **restart serverless** and retry. Give it time to propagate. |
# MAGIC | DNS resolves to a **public** IP | Not routing via the private endpoint | Re-check the private endpoint rule / DNS; you want a private IP. |
# MAGIC | **Step 2 (TCP)** fails after DNS is fine | Connectivity, not naming | Check the endpoint is approved; consider Azure SQL connection policy = **Proxy** (everything on 1433). **Redirect** also needs outbound 11000-11999. |
# MAGIC | **Step 3 (connection)** fails with name resolution | Same DNS issue, hitting it via the real path | Same as DNS row above. |
# MAGIC | **Step 3** fails with a login/auth error | Network is fine, it's credentials | Check the SQL username/password and that the login can reach the database. |
# MAGIC | **Step 5** returns rows | 🎉 Serverless reaches Azure SQL end to end | You're good to build on it. |
# MAGIC
# MAGIC If serverless networking stays fiddly and the goal is mainly to **import/ingest** the data, **Lakeflow Connect**'s SQL Server connector is the managed alternative. Its ingestion gateway runs on classic compute in your own VNet (so it connects to SQL the normal private-endpoint way), and only the downstream pipeline is serverless.
