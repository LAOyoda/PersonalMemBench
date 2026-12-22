"""Controller-local SQLite queue; never put this database on an NFS/SMB share."""
import json
import secrets
import sqlite3
import time
from .common import canonical, digest

class Queue:
    def __init__(self, path, identity):
        self.db = sqlite3.connect(path, timeout=60, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY, rank INTEGER, shard TEXT, body TEXT,
          state TEXT, token TEXT, worker TEXT, lease REAL, attempts INTEGER DEFAULT 0, result TEXT);
        CREATE TABLE IF NOT EXISTS api(op TEXT PRIMARY KEY, hash TEXT, state TEXT, reserve INTEGER,
          cost INTEGER, started REAL, finished REAL, request TEXT, response TEXT);
        """)
        value = canonical(identity)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            old = self.db.execute("SELECT v FROM meta WHERE k='identity'").fetchone()
            if old and old[0] != value:
                raise ValueError("Run identity drift on resume")
            self.db.execute("INSERT OR IGNORE INTO meta VALUES('identity',?)", (value,))
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def enqueue(self, tasks):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            for rank, task in enumerate(tasks):
                key = digest(task)
                shard = digest([task["revision"],task["method"],task["size"],task["persona_id"],task["shared_context_id"]])
                self.db.execute("INSERT OR IGNORE INTO jobs(id,rank,shard,body,state) VALUES(?,?,?,?, 'pending')", (key, rank, shard, canonical(task)))
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def claim(self, worker, lease_seconds=300):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            # Expiration is quarantined, never blindly replay a possibly paid write.
            self.db.execute("UPDATE jobs SET state='quarantined' WHERE state='running' AND lease<?", (time.time(),))
            row = self.db.execute("SELECT * FROM jobs j WHERE state='pending' AND NOT EXISTS (SELECT 1 FROM jobs x WHERE x.shard=j.shard AND x.state IN ('running','quarantined')) ORDER BY rank,id LIMIT 1").fetchone()
            if not row:
                self.db.commit()
                return None
            token = secrets.token_hex(16)
            self.db.execute("UPDATE jobs SET state='running',token=?,worker=?,lease=?,attempts=attempts+1 WHERE id=?", (token, worker, time.time()+lease_seconds, row["id"]))
            self.db.commit()
            return row["id"], token, json.loads(row["body"])
        except BaseException:
            self.db.rollback()
            raise

    def heartbeat(self, key, token, seconds=300):
        cur = self.db.execute("UPDATE jobs SET lease=? WHERE id=? AND token=? AND state='running' AND lease>=?", (time.time()+seconds, key, token, time.time()))
        if cur.rowcount != 1:
            raise RuntimeError("Expired or foreign lease")

    def finish(self, key, token, result):
        cur = self.db.execute("UPDATE jobs SET state='done',result=?,lease=NULL WHERE id=? AND token=? AND state='running' AND lease>=?", (canonical(result), key, token, time.time()))
        if cur.rowcount != 1:
            raise RuntimeError("Stale worker or duplicate result")

    def retry_pre_dispatch(self, key, token, max_attempts=3):
        # Caller proves no durable operation was started for this task.
        if self.db.execute("SELECT 1 FROM api WHERE op LIKE ?", (key+"/%",)).fetchone():
            raise RuntimeError("A dispatched task cannot be automatically retried")
        cur = self.db.execute("UPDATE jobs SET state=CASE WHEN attempts<? THEN 'pending' ELSE 'failed' END,token=NULL WHERE id=? AND token=? AND state='running'", (max_attempts,key,token))
        if cur.rowcount != 1:
            raise RuntimeError("Foreign task")

    def results(self):
        return [json.loads(r[0]) for r in self.db.execute("SELECT result FROM jobs WHERE state='done' ORDER BY rank,id")]

    def close(self):
        self.db.close()
