"""Envelhece as entregas em N dias, para testar a rotina de retenção.

  python3 envelhecer.py <arquivo.db> [dias=40]

Usa o mesmo formato de data do serviço (RFC3339) para que a comparação funcione.
"""
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

db = sys.argv[1]
dias = int(sys.argv[2]) if len(sys.argv) > 2 else 40
alvo = (datetime.now(timezone.utc) - timedelta(days=dias)).strftime("%Y-%m-%dT%H:%M:%S+00:00")

con = sqlite3.connect(db)
cur = con.cursor()
cur.execute("UPDATE entregas SET atualizado_em = ?", (alvo,))
print(f"entregas envelhecidas para {alvo}: {cur.rowcount} linha(s)")
con.commit()

cur.execute("SELECT status, COUNT(*) FROM entregas GROUP BY status")
print("estado antes da limpeza:", cur.fetchall())
con.close()
