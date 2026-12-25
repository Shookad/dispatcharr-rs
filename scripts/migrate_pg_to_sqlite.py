#!/usr/bin/env python3
"""
One-shot migration helper: exports live Dispatcharr PostgreSQL tables into
`/data/dispatcharr.db` (SQLite) for `dispatcharr-rs`.
Run inside `ct105` while the old `dispatcharr` Postgres is reachable, or via `docker exec`.
"""
import json
import sqlite3
import subprocess
import sys


def psql_json(sql: str) -> list[dict]:
    cmd = [
        "docker", "exec", "-i", "dispatcharr",
        "psql", "-U", "dispatch", "-d", "dispatcharr", "-t", "-A",
        "-c", f"SELECT COALESCE(json_agg(t), '[]'::json) FROM ({sql}) t;"
    ]
    out = subprocess.check_output(cmd, text=True).strip()
    return json.loads(out) if out else []


def main(sqlite_path: str) -> None:
    conn = sqlite3.connect(sqlite_path)
    cur = conn.cursor()

    # 1. Users
    for u in psql_json("SELECT id, username, password, email, is_superuser, is_staff, is_active, user_level, stream_limit, api_key, custom_properties FROM accounts_user"):
        cur.execute(
            """INSERT OR REPLACE INTO accounts_user
               (id, username, password, email, is_superuser, is_staff, is_active, user_level, stream_limit, api_key, custom_properties)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                u["id"], u["username"], u["password"], u.get("email") or "",
                int(bool(u["is_superuser"])), int(bool(u["is_staff"])), int(bool(u["is_active"])),
                u.get("user_level", 10), u.get("stream_limit", 0), u.get("api_key"),
                json.dumps(u.get("custom_properties") or {}),
            ),
        )

    # 2. M3U Accounts & Profiles
    for a in psql_json("SELECT id, name, server_url, file_path, max_streams, is_active, status, last_message, locked, account_type, username, password, custom_properties, refresh_interval, stale_stream_days, priority FROM m3u_m3uaccount"):
        cur.execute(
            """INSERT OR REPLACE INTO m3u_m3uaccount
               (id, name, server_url, file_path, max_streams, is_active, status, last_message, locked, account_type, username, password, custom_properties, refresh_interval, stale_stream_days, priority)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                a["id"], a["name"], a.get("server_url"), a.get("file_path"),
                a.get("max_streams", 0), int(bool(a["is_active"])), a.get("status", "idle"),
                a.get("last_message"), int(bool(a["locked"])), a.get("account_type", "STD"),
                a.get("username"), a.get("password"), json.dumps(a.get("custom_properties") or {}),
                a.get("refresh_interval", 0), a.get("stale_stream_days", 7), a.get("priority", 0),
            ),
        )

    # 3. Channel Groups
    for g in psql_json("SELECT id, name, sort_order FROM dispatcharr_channels_channelgroup"):
        cur.execute(
            "INSERT OR REPLACE INTO channels_channelgroup (id, name, sort_order) VALUES (?, ?, ?)",
            (g["id"], g["name"], g.get("sort_order")),
        )

    # 4. Streams
    for s in psql_json("SELECT id, name, url, m3u_account_id, logo_url, tvg_id, channel_group_id, stream_profile_id, stream_hash, is_custom, is_catchup, catchup_days, is_adult, is_radio, custom_properties FROM dispatcharr_channels_stream"):
        cur.execute(
            """INSERT OR REPLACE INTO channels_stream
               (id, name, url, m3u_account_id, logo_url, tvg_id, channel_group_id, stream_profile_id, stream_hash, is_custom, is_catchup, catchup_days, is_adult, is_radio, custom_properties)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                s["id"], s["name"], s.get("url"), s.get("m3u_account_id"), s.get("logo_url"),
                s.get("tvg_id"), s.get("channel_group_id"), s.get("stream_profile_id"),
                s.get("stream_hash"), int(bool(s.get("is_custom"))), int(bool(s.get("is_catchup"))),
                s.get("catchup_days", 0), int(bool(s.get("is_adult"))), int(bool(s.get("is_radio"))),
                json.dumps(s.get("custom_properties") or {}),
            ),
        )

    # 5. Channels
    for c in psql_json("SELECT id, uuid, channel_number, name, channel_group_id, logo_id, tvg_id, stream_profile_id, user_level, auto_created FROM dispatcharr_channels_channel"):
        cur.execute(
            """INSERT OR REPLACE INTO channels_channel
               (id, uuid, channel_number, name, channel_group_id, logo_id, tvg_id, stream_profile_id, user_level, auto_created, custom_properties)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                c["id"], c["uuid"], c.get("channel_number"), c["name"],
                c.get("channel_group_id"), c.get("logo_id"), c.get("tvg_id"),
                c.get("stream_profile_id"), c.get("user_level", 0),
                int(bool(c.get("auto_created"))), "{}",
            ),
        )

    # 6. Channel <-> Stream links
    for cs in psql_json('SELECT id, channel_id, stream_id, "order" FROM dispatcharr_channels_channelstream'):
        cur.execute(
            'INSERT OR REPLACE INTO channels_channelstream (id, channel_id, stream_id, "order") VALUES (?, ?, ?, ?)',
            (cs["id"], cs["channel_id"], cs["stream_id"], cs.get("order", 0)),
        )

    conn.commit()
    conn.close()
    print(f"Successfully migrated Dispatcharr data to {sqlite_path}")


if __name__ == "__main__":
    target = sys.argv[1] if len(sys.argv) > 1 else "/opt/media-stack/dispatcharr/dispatcharr.db"
    main(target)
