
import os
import psycopg


def check_database():
    database_url = os.getenv("DATABASE_URL")

    if not database_url:
        return {
            "status": "error",
            "message": "DATABASE_URL is not configured",
        }

    try:
        with psycopg.connect(
            database_url,
            connect_timeout=10,
        ) as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT
                        current_database(),
                        version()
                """)
                row = cur.fetchone()

        return {
            "status": "ok",
            "database": row[0],
            "postgres_version": row[1],
        }

    except Exception:
        return {
            "status": "error",
            "message": "Database connection failed",
        }
