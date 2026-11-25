"""Auth + vending checks against the slate catalog with real clients. args: <table>"""
import json, sys, duckdb
from pyiceberg.exceptions import ForbiddenError, OAuthError
from common import catalog

name = sys.argv[1]
out = {}
# 1. a read-only client can load but not write
ro = catalog("analyst:analyst-secret")
t = ro.load_table(f"analytics.{name}")
try:
    ro.create_namespace("should_fail")
    out["readOnlyWriteBlocked"] = False
except ForbiddenError:
    out["readOnlyWriteBlocked"] = True
# 2. bad secret is refused
try:
    catalog("analyst:wrong").list_namespaces()
    out["badSecretRefused"] = False
except (OAuthError, Exception) as e:
    out["badSecretRefused"] = "invalid_client" in str(e) or isinstance(e, OAuthError)
# 3. vended credentials: no S3 keys configured client-side, data still readable
v = catalog("analyst:analyst-secret", storage=False).load_table(f"analytics.{name}")
out["vendedConfigKeys"] = sorted(k for k in v.io.properties if k.startswith("s3."))
out["vendedScanRows"] = v.scan(selected_fields=("uuid",), limit=1000).to_arrow().num_rows
# 4. DuckDB with OAuth2 + vended credentials (no S3 secret at all)
con = duckdb.connect()
con.execute("LOAD httpfs; LOAD iceberg; LOAD avro;")
con.execute("CREATE SECRET cat (TYPE ICEBERG, CLIENT_ID 'analyst', CLIENT_SECRET 'analyst-secret', OAUTH2_SERVER_URI 'http://slate-an-catalog:8181/v1/oauth/tokens')")
con.execute("ATTACH 'warehouse' AS lake (TYPE ICEBERG, ENDPOINT 'http://slate-an-catalog:8181', SECRET cat, ACCESS_DELEGATION_MODE 'vended_credentials')")
out["duckdbVendedCount"] = con.execute(f"SELECT count(*) FROM lake.analytics.{name}").fetchone()[0]
print(json.dumps(out))
