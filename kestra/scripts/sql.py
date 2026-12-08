"""Ejecuta SQL ad-hoc contra Snowflake y muestra el resultado en tabla.

Utilidad de desarrollo y verificacion, no parte del pipeline.

Uso:
    docker run --rm -i --env-file .env pset2-ingesta python sql.py < consulta.sql
    docker run --rm --env-file .env pset2-ingesta python sql.py -c "SELECT 1"
"""
import argparse
import sys

from sf import conectar


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("-c", "--comando", help="SQL a ejecutar; si falta, se lee de stdin")
    ap.add_argument("--schema", default=None)
    args = ap.parse_args()

    sql = args.comando if args.comando else sys.stdin.read()
    sentencias = [s.strip() for s in sql.split(";") if s.strip()]

    cn = conectar(args.schema)
    cur = cn.cursor()
    try:
        for s in sentencias:
            cur.execute(s)
            cols = [d[0] for d in cur.description] if cur.description else []
            filas = cur.fetchall() if cur.description else []
            if cols:
                print(" | ".join(cols))
                print("-" * 80)
                for f in filas[:60]:
                    print(" | ".join("NULL" if v is None else str(v) for v in f))
                if len(filas) > 60:
                    print(f"... ({len(filas)} filas en total)")
            print()
    finally:
        cur.close()
        cn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
