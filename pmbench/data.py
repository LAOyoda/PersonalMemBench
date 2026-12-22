"""Byte-indexed contexts: at most one shared history is decoded at a time."""
from __future__ import annotations
import ast
import csv
import json
import sqlite3
from dataclasses import dataclass, asdict
from pathlib import Path
from .common import file_hash, digest

SIZES = ("32k", "128k", "1M")
TYPES = (
    "recall_user_shared_facts", "provide_preference_aligned_recommendations", "suggest_new_ideas",
    "recalling_the_reasons_behind_previous_updates", "track_full_preference_evolution",
    "generalizing_to_new_scenarios", "recalling_facts_mentioned_by_the_user",
)

@dataclass(frozen=True)
class Question:
    size: str
    persona_id: str
    question_id: str
    question_type: str
    shared_context_id: str
    end_index: int
    question: str
    options_raw: str
    options: tuple

    def public(self):
        # Only these two fields ever reach the Reader/retrieval query.
        return {"question": self.question, "options": self.options_raw}

    def route(self):
        return {k: v for k, v in asdict(self).items() if k not in {"question", "options_raw", "options"}}

def questions(path, size):
    seen = set()
    with Path(path).open(encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            opts = ast.literal_eval(row["all_options"])
            if not isinstance(opts, list) or len(opts) != 4 or any(not isinstance(x, str) for x in opts):
                raise ValueError("Expected four unmodified option strings")
            if [x[:3] for x in opts] != ["(a)", "(b)", "(c)", "(d)"]:
                raise ValueError("Official option labels/order differ")
            key = row["question_id"]
            if key in seen:
                raise ValueError("Duplicate question_id within split")
            seen.add(key)
            yield Question(size, row["persona_id"], key, row["question_type"], row["shared_context_id"],
                           int(row["end_index_in_shared_context"]), row["user_question_or_message"], row["all_options"], tuple(opts))

def validate_messages(messages):
    if not isinstance(messages, list):
        raise ValueError("History must be a list")
    for m in messages:
        if not isinstance(m, dict) or set(m) != {"role", "content"} or m["role"] not in {"user", "assistant", "system"} or not isinstance(m["content"], str):
            raise ValueError("Unsupported official message shape; never silently drop fields")

class HistoryPrefix(list):
    """Proof of the source length needed for official Python negative-index slicing."""
    def __init__(self, messages, context_id, source_length, requested_end):
        super().__init__(messages)
        self.context_id, self.source_length, self.requested_end = context_id, source_length, requested_end

class ContextIndex:
    def __init__(self, source, index):
        self.source, self.index = Path(source), Path(index)
        self.index.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.index, timeout=60)
        self.db.executescript("CREATE TABLE IF NOT EXISTS contexts(id TEXT PRIMARY KEY, offset INTEGER, length INTEGER, n INTEGER); CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);")

    def build(self):
        h = file_hash(self.source)
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            # Two workers may open a fresh shared local index simultaneously.
            # Check the marker inside the same write transaction as population.
            old = self.db.execute("SELECT v FROM meta WHERE k='sha256'").fetchone()
            if old:
                if old[0] != h:
                    raise ValueError("Context source changed")
                return
            self.db.execute("DELETE FROM contexts")
            with self.source.open("rb") as f:
                while True:
                    offset = f.tell()
                    line = f.readline()
                    if not line:
                        break
                    value = json.loads(line)
                    if not isinstance(value, dict):
                        raise ValueError("JSONL entries must map ids to histories")
                    for key, messages in value.items():
                        validate_messages(messages)
                        self.db.execute("INSERT INTO contexts VALUES(?,?,?,?)", (key, offset, len(line), len(messages)))
            self.db.execute("INSERT INTO meta VALUES('sha256',?)", (h,))

    def prefix(self, context_id, end):
        row = self.db.execute("SELECT offset,length,n FROM contexts WHERE id=?", (context_id,)).fetchone()
        if row is None or type(end) is not int:
            raise ValueError("Unknown history or noninteger exclusive cutoff")
        with self.source.open("rb") as f:
            f.seek(row[0])
            data = json.loads(f.read(row[1]))[context_id][:end]
        validate_messages(data)
        return HistoryPrefix(data, context_id, row[2], end)

    def close(self):
        self.db.close()

def observations(messages):
    """Preserve every role/content byte and order; group user+following assistant.

    A trailing user at an odd cutoff is legal. System messages are their own
    unit and unsupported framework bindings must fail rather than discard them.
    """
    batch = []
    for i, msg in enumerate(messages):
        if batch and (msg["role"] != "assistant" or batch[-1]["role"] == "assistant"):
            yield batch
            batch = []
        batch.append(dict(msg))
        if msg["role"] in {"assistant", "system"}:
            yield batch
            batch = []
    if batch:
        yield batch

def namespace(revision, config_hash, method, q, run_id):
    return "pmv1_" + digest([revision, config_hash, method, run_id, q.size, q.persona_id, q.shared_context_id, q.end_index, q.question_id])[:40]
