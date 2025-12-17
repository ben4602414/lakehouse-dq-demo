import duckdb

con = duckdb.connect("bi/duckdb/bi.duckdb")
print(con.execute("SHOW TABLES").fetchall())
con.close()
