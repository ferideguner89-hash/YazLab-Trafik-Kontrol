import json
import sqlite3
from pathlib import Path


class WindowState:

    def __init__(self, state_location):
        state_dir = Path(state_location)
        state_dir.mkdir(parents=True, exist_ok=True)

        self.connection = sqlite3.connect(
            str(state_dir / "window_state.db"),
            timeout=30,
        )

        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=FULL")

        self.initialize_tables()

    def initialize_tables(self):
        with self.connection:
            self.connection.execute("""
                CREATE TABLE IF NOT EXISTS pending_records (
                    window_key TEXT NOT NULL,
                    record_key TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    PRIMARY KEY (window_key, record_key)
                )
            """)

            self.connection.execute("""
                CREATE TABLE IF NOT EXISTS published_windows (
                    window_key TEXT PRIMARY KEY,
                    published_at TEXT NOT NULL
                        DEFAULT CURRENT_TIMESTAMP
                )
            """)

    def is_published(self, window_key):
        result = self.connection.execute(
            """
            SELECT 1
            FROM published_windows
            WHERE window_key = ?
            """,
            (window_key,),
        ).fetchone()

        return result is not None

    def add_records(self, records):
        affected_windows = set()

        with self.connection:
            for window_key, record_key, payload in records:

                if self.is_published(window_key):
                    continue

                serialized_payload = json.dumps(
                    payload,
                    ensure_ascii=False,
                    sort_keys=True,
                    default=str,
                )

                existing = self.connection.execute(
                    """
                    SELECT payload
                    FROM pending_records
                    WHERE window_key = ?
                    AND record_key = ?
                    """,
                    (window_key, record_key),
                ).fetchone()

                if existing is not None:
                    if existing[0] != serialized_payload:
                        raise ValueError(
                            "Conflicting duplicate record: "
                            f"{window_key} / {record_key}"
                        )
                else:
                    self.connection.execute(
                        """
                        INSERT INTO pending_records (
                            window_key,
                            record_key,
                            payload
                        )
                        VALUES (?, ?, ?)
                        """,
                        (
                            window_key,
                            record_key,
                            serialized_payload,
                        ),
                    )

                affected_windows.add(window_key)

        return affected_windows

    def get_records(self, window_key):
        rows = self.connection.execute(
            """
            SELECT payload
            FROM pending_records
            WHERE window_key = ?
            ORDER BY record_key
            """,
            (window_key,),
        ).fetchall()

        return [
            json.loads(row[0])
            for row in rows
        ]

    def get_pending_windows(self):
        rows = self.connection.execute(
            """
            SELECT DISTINCT window_key
            FROM pending_records
            ORDER BY window_key
            """
        ).fetchall()

        return [row[0] for row in rows]

    def mark_published(self, window_key):
        with self.connection:
            self.connection.execute(
                """
                INSERT OR IGNORE INTO published_windows (
                    window_key
                )
                VALUES (?)
                """,
                (window_key,),
            )

            self.connection.execute(
                """
                DELETE FROM pending_records
                WHERE window_key = ?
                """,
                (window_key,),
            )

    def close(self):
        self.connection.close()