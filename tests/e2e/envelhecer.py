"""Envelhece as deliveries em N days, para testar a rotina de retenção.

  python3 envelhecer.py <file.db> [days=40]

Usa o mesmo formato de data do serviço (RFC3339) para que a comparação funcione.
"""
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

db = sys.argv[1]
days = int(sys.argv[2]) if len(sys.argv) > 2 else 40
alvo = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%S+00:00")

con = sqlite3.connect(db)
cur = con.cursor()
cur.execute("UPDATE deliveries SET updated_at = ?", (alvo,))
print(f"deliveries envelhecidas para {alvo}: {cur.rowcount} linha(s)")
con.commit()

cur.execute("SELECT status, COUNT(*) FROM deliveries GROUP BY status")
print("estado antes da cleanup:", cur.fetchall())
con.close()
