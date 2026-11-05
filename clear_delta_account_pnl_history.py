"""Clear the account-wide PnL history database without removing its schema."""

import argparse
from contextlib import closing
from pathlib import Path
import sqlite3
import sys


DATABASE_PATH = Path(__file__).resolve().with_name(
    "delta_account_pnl_history.sqlite3"
)
REQUIRED_TABLES = {"pnl_polls", "position_pnl"}


def clear_database(database_path=DATABASE_PATH):
    """Delete saved poll and position history, preserving the database schema."""
    if not database_path.is_file():
        raise FileNotFoundError(f"Database not found: {database_path}")

    with closing(sqlite3.connect(database_path, timeout=10)) as connection:
        connection.execute("PRAGMA foreign_keys = ON")
        with connection:
            tables = {
                row[0]
                for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table'"
                )
            }
            missing_tables = REQUIRED_TABLES - tables
            if missing_tables:
                missing = ", ".join(sorted(missing_tables))
                raise RuntimeError(
                    f"Database is missing expected table(s): {missing}"
                )

            connection.execute("DELETE FROM position_pnl")
            connection.execute("DELETE FROM pnl_polls")
            connection.execute(
                "DELETE FROM sqlite_sequence WHERE name = 'pnl_polls'"
            )

        remaining = {
            table: connection.execute(
                f"SELECT COUNT(*) FROM {table}"
            ).fetchone()[0]
            for table in REQUIRED_TABLES
        }
        if any(remaining.values()):
            raise RuntimeError(f"Database was not emptied: {remaining}")


def main():
    parser = argparse.ArgumentParser(
        description="Delete all saved PnL polls and positions from the monitor database."
    )
    parser.add_argument(
        "-y",
        "--yes",
        action="store_true",
        help="skip the interactive confirmation",
    )
    args = parser.parse_args()

    if not args.yes:
        print(f"This will permanently clear all PnL history in:\n{DATABASE_PATH}")
        confirmation = input(
            f'Type "{DATABASE_PATH.name}" to continue: '
        ).strip()
        if confirmation != DATABASE_PATH.name:
            print("Confirmation did not match; database was not changed.")
            return 1

    try:
        clear_database()
    except (OSError, sqlite3.Error, RuntimeError) as exc:
        print(f"Failed to clear PnL history: {exc}", file=sys.stderr)
        return 1

    print(f"Cleared PnL history in {DATABASE_PATH}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
