import os
import sqlite3
import asyncio
import aiosqlite
from typing import List, Dict, Any, Optional
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
import json

SQLITE_DIR = "hospital_queues"
TOKENS_DB_PATH = os.path.join(SQLITE_DIR, "tokens.db")

def get_sqlite_db_path(hospital_id: int) -> str:
    if not os.path.exists(SQLITE_DIR):
        os.makedirs(SQLITE_DIR)
    return os.path.join(SQLITE_DIR, f"hospital_{hospital_id}.db")

def init_tokens_db():
    if not os.path.exists(SQLITE_DIR):
        os.makedirs(SQLITE_DIR)
    conn = sqlite3.connect(TOKENS_DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL;")
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS jwt_tokens (
            jti TEXT PRIMARY KEY,
            sub TEXT NOT NULL,
            token TEXT NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            expires_at TIMESTAMP NOT NULL
        )
    """)
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_sub ON jwt_tokens(sub)")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_expires_at ON jwt_tokens(expires_at)")
    conn.commit()
    conn.close()

def add_token(jti: str, sub: str, token: str, ttl_seconds: int):
    conn = sqlite3.connect(TOKENS_DB_PATH)
    cursor = conn.cursor()
    expires_at = datetime.utcnow() + timedelta(seconds=ttl_seconds)
    cursor.execute("""
        INSERT OR REPLACE INTO jwt_tokens (jti, sub, token, expires_at)
        VALUES (?, ?, ?, ?)
    """, (jti, sub, token, expires_at.isoformat()))
    conn.commit()
    conn.close()

def get_token(jti: str) -> Optional[Dict]:
    conn = sqlite3.connect(TOKENS_DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    cursor.execute("SELECT jti, sub, token, created_at, expires_at FROM jwt_tokens WHERE jti = ?", (jti,))
    row = cursor.fetchone()
    conn.close()
    if row:
        return dict(row)
    return None

def delete_token(jti: str) -> bool:
    conn = sqlite3.connect(TOKENS_DB_PATH)
    cursor = conn.cursor()
    cursor.execute("DELETE FROM jwt_tokens WHERE jti = ?", (jti,))
    deleted = cursor.rowcount > 0
    conn.commit()
    conn.close()
    return deleted

def delete_tokens_by_sub(sub: str) -> int:
    conn = sqlite3.connect(TOKENS_DB_PATH)
    cursor = conn.cursor()
    cursor.execute("DELETE FROM jwt_tokens WHERE sub = ?", (sub,))
    deleted = cursor.rowcount
    conn.commit()
    conn.close()
    return deleted

def cleanup_expired_tokens() -> int:
    conn = sqlite3.connect(TOKENS_DB_PATH)
    cursor = conn.cursor()
    cursor.execute("DELETE FROM jwt_tokens WHERE expires_at < ?", (datetime.utcnow().isoformat(),))
    deleted = cursor.rowcount
    conn.commit()
    conn.close()
    return deleted

def setup_hospital_sqlite_db(hospital_id: int, hospital_name: str, doctors: List[int]):
    db_path = get_sqlite_db_path(hospital_id)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL;")
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS queue_active (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            hospital_id INTEGER,
            doctor_id INTEGER,
            room_number INTEGER,
            user_id INTEGER,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    cursor.execute("""
        CREATE INDEX IF NOT EXISTS idx_queue_lookup 
        ON queue_active(hospital_id, doctor_id, room_number, created_at)
    """)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS room_status (
            hospital_id INTEGER,
            doctor_id INTEGER,
            room_number INTEGER,
            is_active BOOLEAN DEFAULT 1,
            reason TEXT DEFAULT '',
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (hospital_id, doctor_id, room_number)
        )
    """)
    for doctor_id in doctors:
        for room_number in range(1, 6):
            cursor.execute("""
                INSERT OR IGNORE INTO room_status (hospital_id, doctor_id, room_number, is_active, reason)
                VALUES (?, ?, ?, ?, ?)
            """, (hospital_id, doctor_id, room_number, True, ""))
    conn.commit()
    conn.close()

def delete_hospital_sqlite_db(hospital_id: int):
    db_path = get_sqlite_db_path(hospital_id)
    if os.path.exists(db_path):
        os.remove(db_path)

def add_doctor_to_sqlite(hospital_id: int, doctor_id: int):
    db_path = get_sqlite_db_path(hospital_id)
    if not os.path.exists(db_path):
        return
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    for room_number in range(1, 6):
        cursor.execute("""
            INSERT OR IGNORE INTO room_status (hospital_id, doctor_id, room_number, is_active, reason)
            VALUES (?, ?, ?, ?, ?)
        """, (hospital_id, doctor_id, room_number, True, ""))
    conn.commit()
    conn.close()

def remove_doctor_from_sqlite(hospital_id: int, doctor_id: int):
    db_path = get_sqlite_db_path(hospital_id)
    if not os.path.exists(db_path):
        return
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    cursor.execute("DELETE FROM room_status WHERE hospital_id = ? AND doctor_id = ?", (hospital_id, doctor_id))
    cursor.execute("DELETE FROM queue_active WHERE hospital_id = ? AND doctor_id = ?", (hospital_id, doctor_id))
    conn.commit()
    conn.close()

def update_room_status(hospital_id: int, doctor_id: int, room_number: int, is_active: bool, reason: str = ""):
    db_path = get_sqlite_db_path(hospital_id)
    if not os.path.exists(db_path):
        return False
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    cursor.execute("""
        UPDATE room_status 
        SET is_active = ?, reason = ?, updated_at = CURRENT_TIMESTAMP
        WHERE hospital_id = ? AND doctor_id = ? AND room_number = ?
    """, (is_active, reason, hospital_id, doctor_id, room_number))
    conn.commit()
    affected = cursor.rowcount
    conn.close()
    return affected > 0

def get_rooms_status(hospital_id: int) -> List[Dict]:
    db_path = get_sqlite_db_path(hospital_id)
    if not os.path.exists(db_path):
        return []
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    cursor.execute("""
        SELECT doctor_id, room_number, is_active, reason, updated_at
        FROM room_status
        WHERE hospital_id = ?
        ORDER BY doctor_id, room_number
    """, (hospital_id,))
    rows = cursor.fetchall()
    conn.close()
    return [dict(row) for row in rows]

def get_doctor_rooms(hospital_id: int, doctor_id: int) -> List[Dict]:
    db_path = get_sqlite_db_path(hospital_id)
    if not os.path.exists(db_path):
        return []
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    cursor.execute("""
        SELECT room_number, is_active, reason, updated_at
        FROM room_status
        WHERE hospital_id = ? AND doctor_id = ?
        ORDER BY room_number
    """, (hospital_id, doctor_id))
    rows = cursor.fetchall()
    conn.close()
    return [dict(row) for row in rows]

def add_to_queue(hospital_id: int, doctor_id: int, room_number: int, user_id: int) -> Optional[int]:
    db_path = get_sqlite_db_path(hospital_id)
    if not os.path.exists(db_path):
        return None
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    cursor.execute("SELECT id FROM queue_active WHERE user_id = ?", (user_id,))
    if cursor.fetchone():
        conn.close()
        return None
    cursor.execute("""
        INSERT INTO queue_active (hospital_id, doctor_id, room_number, user_id)
        VALUES (?, ?, ?, ?)
    """, (hospital_id, doctor_id, room_number, user_id))
    conn.commit()
    queue_id = cursor.lastrowid
    conn.close()
    return queue_id

def remove_from_queue(hospital_id: int, doctor_id: int, room_number: int, user_id: int) -> bool:
    db_path = get_sqlite_db_path(hospital_id)
    if not os.path.exists(db_path):
        return False
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    cursor.execute("""
        DELETE FROM queue_active
        WHERE hospital_id = ? AND doctor_id = ? AND room_number = ? AND user_id = ?
    """, (hospital_id, doctor_id, room_number, user_id))
    conn.commit()
    deleted = cursor.rowcount > 0
    conn.close()
    return deleted

def get_queue_position(hospital_id: int, doctor_id: int, room_number: int, user_id: int) -> Dict:
    db_path = get_sqlite_db_path(hospital_id)
    if not os.path.exists(db_path):
        return {"position": -1, "queue_length": 0, "estimated_wait_minutes": 0}
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    cursor.execute("""
        SELECT id, created_at FROM queue_active
        WHERE hospital_id = ? AND doctor_id = ? AND room_number = ? AND user_id = ?
    """, (hospital_id, doctor_id, room_number, user_id))
    entry = cursor.fetchone()
    if not entry:
        conn.close()
        return {"position": -1, "queue_length": 0, "estimated_wait_minutes": 0}
    entry_id, created_at = entry
    cursor.execute("""
        SELECT COUNT(*) FROM queue_active
        WHERE hospital_id = ? AND doctor_id = ? AND room_number = ? AND id < ?
    """, (hospital_id, doctor_id, room_number, entry_id))
    position = cursor.fetchone()[0] + 1
    cursor.execute("""
        SELECT COUNT(*) FROM queue_active
        WHERE hospital_id = ? AND doctor_id = ? AND room_number = ?
    """, (hospital_id, doctor_id, room_number))
    queue_length = cursor.fetchone()[0]
    conn.close()
    return {"position": position, "queue_length": queue_length, "estimated_wait_minutes": position * 15 if position > 0 else 0}

def get_full_queue(hospital_id: int, doctor_id: int, room_number: int) -> List[Dict]:
    db_path = get_sqlite_db_path(hospital_id)
    if not os.path.exists(db_path):
        return []
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    cursor.execute("""
        SELECT id, user_id, created_at
        FROM queue_active
        WHERE hospital_id = ? AND doctor_id = ? AND room_number = ?
        ORDER BY created_at ASC
    """, (hospital_id, doctor_id, room_number))
    rows = cursor.fetchall()
    conn.close()
    result = []
    for idx, row in enumerate(rows):
        result.append({
            "queue_id": row["id"],
            "position": idx + 1,
            "user_id": row["user_id"],
            "created_at": row["created_at"]
        })
    return result

def remove_first_from_queue(hospital_id: int, doctor_id: int, room_number: int) -> Optional[Dict]:
    db_path = get_sqlite_db_path(hospital_id)
    if not os.path.exists(db_path):
        return None
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    cursor.execute("""
        SELECT id, user_id, created_at
        FROM queue_active
        WHERE hospital_id = ? AND doctor_id = ? AND room_number = ?
        ORDER BY created_at ASC LIMIT 1
    """, (hospital_id, doctor_id, room_number))
    first = cursor.fetchone()
    if not first:
        conn.close()
        return None
    queue_id, user_id, created_at = first
    cursor.execute("DELETE FROM queue_active WHERE id = ?", (queue_id,))
    conn.commit()
    conn.close()
    return {"queue_id": queue_id, "user_id": user_id, "created_at": created_at}

def get_queue_record_by_id(hospital_id: int, doctor_id: int, room_number: int, queue_id: int) -> Optional[Dict]:
    db_path = get_sqlite_db_path(hospital_id)
    if not os.path.exists(db_path):
        return None
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    cursor.execute("""
        SELECT id, user_id, created_at
        FROM queue_active
        WHERE hospital_id = ? AND doctor_id = ? AND room_number = ? AND id = ?
    """, (hospital_id, doctor_id, room_number, queue_id))
    row = cursor.fetchone()
    conn.close()
    if row:
        return dict(row)
    return None

def clear_all_queue_data():
    if not os.path.exists(SQLITE_DIR):
        return
    for filename in os.listdir(SQLITE_DIR):
        if filename.endswith(".db") and filename != "tokens.db":
            db_path = os.path.join(SQLITE_DIR, filename)
            conn = sqlite3.connect(db_path)
            conn.execute("DELETE FROM queue_active;")
            conn.execute("UPDATE room_status SET is_active = 1, reason = '';")
            conn.commit()
            conn.close()