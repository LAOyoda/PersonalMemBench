"""Review excerpts. Deployment globals, run records and entry points omitted."""

from __future__ import annotations

import hashlib

import math

import os

from dataclasses import asdict, dataclass

from pathlib import Path

from typing import Any, Mapping, Protocol, Sequence

from personalmembench.core_memory.accounting import AccountingEvent, AccountingLedger

from personalmembench.core_memory.interface import CoreMemorySystem

from personalmembench.core_memory.manifests import load_manifest, verify_file_manifest

from personalmembench.core_memory.models import MemoryItem, RetrievalResult, WriteReceipt, messages_to_exchange

from personalmembench.core_memory.serialization import serialize_memory_items

class Embedder(Protocol):
    dimension: int
    def encode(self, texts: Sequence[str]) -> list[list[float]]: ...

class MiniLMEmbedder:
    dimension = 384

    def __init__(self, *, model_path: Path, manifest_path: Path, device: str = "cpu") -> None:
        self.model_path = model_path.resolve()
        manifest = load_manifest(manifest_path)
        verify_file_manifest(self.model_path, manifest["files"])
        os.environ["HF_HUB_OFFLINE"] = "1"
        os.environ["TRANSFORMERS_OFFLINE"] = "1"
        from sentence_transformers import SentenceTransformer  # lazy optional dependency
        self.model = SentenceTransformer(
            str(self.model_path), device=device, local_files_only=True,
        )
        self.model.max_seq_length = int(manifest["runtime"]["max_sequence_length"])

    def encode(self, texts: Sequence[str]) -> list[list[float]]:
        vectors = self.model.encode(
            list(texts), convert_to_numpy=True, normalize_embeddings=False,
            show_progress_bar=False,
        )
        return [[float(value) for value in row] for row in vectors]

@dataclass(frozen=True)
class ExchangeUnit:
    memory_id: str
    event_time: str
    content: str
    vector: tuple[float, ...]
    observation_index: int
    session_id: str

def query_text(current_probe: str, candidates: Sequence[Mapping[str, str]]) -> str:
    parts = ["current_probe", str(current_probe), "candidates"]
    for candidate in candidates:
        parts.extend((str(candidate["label"]), str(candidate["description"])))
    return "\n".join(parts)

def _cosine(left: Sequence[float], right: Sequence[float]) -> float:
    numerator = sum(a * b for a, b in zip(left, right))
    left_norm = math.sqrt(sum(value * value for value in left))
    right_norm = math.sqrt(sum(value * value for value in right))
    if not left_norm or not right_norm:
        return 0.0
    return numerator / (left_norm * right_norm)

class NaiveRagCoreV1(CoreMemorySystem):
    def __init__(
        self, *, user_id: str, embedder: Embedder, config_hash: str,
        ledger: AccountingLedger | None = None,
    ) -> None:
        self.user_id = user_id
        self.embedder = embedder
        self.config_hash = config_hash
        self.ledger = ledger or AccountingLedger()
        self.units: list[ExchangeUnit] = []
        self._operations: dict[str, tuple[str, WriteReceipt]] = {}
        self._sealed: set[str] = set()
        self._evaluated: set[str] = set()
        self._restored_checkpoint: str | None = None

    def _user(self, user_id: str) -> None:
        if user_id != self.user_id:
            raise PermissionError("cross-user Naive RAG access rejected")

    def observe(
        self, user_id: str, session_id: str, messages: Sequence[Mapping[str, str]],
        event_time: str, metadata: Mapping[str, Any],
    ) -> WriteReceipt:
        self._user(user_id)
        forbidden = set(metadata) & {"probe", "query", "candidates", "gold", "evaluator", "utility"}
        if forbidden:
            raise ValueError(f"forbidden observation metadata: {sorted(forbidden)}")
        index = int(metadata["observation_index"])
        source_id = str(metadata["source_event_id"])
        op_id = hashlib.sha256(
            f"{METHOD_ID}:{user_id}:{session_id}:{source_id}:{index}:{self.config_hash}".encode("utf-8")
        ).hexdigest()
        content = messages_to_exchange(messages)
        payload_hash = hashlib.sha256(
            f"{session_id}\0{event_time}\0{content}\0{index}\0{source_id}".encode("utf-8")
        ).hexdigest()
        existing = self._operations.get(op_id)
        if existing is not None:
            if existing[0] != payload_hash:
                raise ValueError("conflicting Naive RAG operation")
            return existing[1]
        if index != len(self.units) + 1:
            raise ValueError("Naive RAG observations must be contiguous")
        if index == 21 and "CP20" not in self._sealed & self._evaluated:
            raise RuntimeError("CP20 must be sealed and fully evaluated before event 21")
        if index > 80:
            raise ValueError("Core v1 has no event after 80")
        vector = tuple(self.embedder.encode([content])[0])
        memory_id = hashlib.sha256(f"{METHOD_ID}:{op_id}".encode("utf-8")).hexdigest()
        unit = ExchangeUnit(memory_id, event_time, content, vector, index, session_id)
        self.units.append(unit)
        receipt = WriteReceipt(user_id, op_id, memory_id, state_hash=payload_hash)
        self._operations[op_id] = (payload_hash, receipt)
        self.ledger.record(AccountingEvent(
            component="embedding_write", operation_id=op_id,
            metadata={"documents": 1, "dimension": len(vector)},
        ))
        return receipt

    def await_ready(self, user_id: str, write_receipt: WriteReceipt) -> WriteReceipt:
        self._user(user_id)
        if write_receipt.user_id != user_id:
            raise PermissionError("receipt belongs to another user")
        existing = self._operations.get(write_receipt.operation_id)
        if existing is None or existing[1] != write_receipt:
            raise RuntimeError("unknown receipt")
        return write_receipt

    def retrieve(
        self, user_id: str, query: str, top_k: int = RETRIEVAL_K,
        as_of: str | None = None, token_budget: int = 1024,
    ) -> RetrievalResult:
        self._user(user_id)
        if top_k != RETRIEVAL_K:
            raise ValueError("naive_rag_core_v1 ranks all eligible exchanges with top_k=80 ceiling")
        if as_of not in (None, "current", self._restored_checkpoint):
            raise ValueError("unsupported as_of")
        query_vector = self.embedder.encode([query])[0]
        scored = [(_cosine(unit.vector, query_vector), unit) for unit in self.units]
        ranked = sorted(scored, key=lambda pair: (-pair[0], pair[1].memory_id))[:top_k]
        items = tuple(
            MemoryItem(
                memory_id=unit.memory_id, event_time=unit.event_time, content=unit.content,
                score=score, score_semantics="cosine_similarity", retrieval_rank=rank,
            )
            for rank, (score, unit) in enumerate(ranked, 1)
        )
        serialized = serialize_memory_items(items, token_budget=token_budget)
        trace = {
            "method_id": METHOD_ID,
            "eligible_count": len(self.units),
            "requested_k": top_k,
            "ranked_ids": [item.memory_id for item in items],
            "scores": {item.memory_id: item.score for item in items},
            "accepted_ids": list(serialized.accepted_ids),
            "dropped_ids": list(serialized.dropped_ids),
            "presentation_ids": list(serialized.presentation_ids),
            "serialized_memory_sha256": serialized.sha256,
        }
        self.ledger.record(AccountingEvent(
            component="embedding_query", operation_id=serialized.sha256,
            metadata={"queries": 1, "dimension": len(query_vector)},
        ))
        return RetrievalResult(
            user_id=user_id, query=query, requested_k=top_k, items=items,
            serialized_memory=serialized.serialized_memory,
            accepted_ids=serialized.accepted_ids, dropped_ids=serialized.dropped_ids,
            presentation_ids=serialized.presentation_ids,
            tokens_before_budget=serialized.tokens_before_budget,
            tokens_after_budget=serialized.tokens_after_budget, trace=trace,
        )

    def list_or_export(self, user_id: str) -> tuple[MemoryItem, ...]:
        self._user(user_id)
        return tuple(
            MemoryItem(memory_id=unit.memory_id, event_time=unit.event_time, content=unit.content)
            for unit in self.units
        )

    def delete(
        self, user_id: str, memory_id: str | None = None,
        scope: Mapping[str, Any] | None = None,
    ) -> tuple[str, ...]:
        self._user(user_id)
        if memory_id is None and not (scope or {}).get("all"):
            raise ValueError("Naive RAG admin delete supports memory_id or all")
        targets = {memory_id} if memory_id else {unit.memory_id for unit in self.units}
        before = {unit.memory_id for unit in self.units}
        self.units = [unit for unit in self.units if unit.memory_id not in targets]
        return tuple(sorted(before - {unit.memory_id for unit in self.units}))

    def reset(self, user_id: str) -> None:
        self._user(user_id)
        self.units.clear()
        self._operations.clear()
        self._sealed.clear()
        self._evaluated.clear()
        self._restored_checkpoint = None

    def mark_checkpoint_sealed(self, checkpoint_id: str) -> None:
        expected = {"CP20": 20, "CP80": 80}.get(checkpoint_id)
        if expected is None or len(self.units) != expected:
            raise RuntimeError(f"cannot seal {checkpoint_id} with {len(self.units)} units")
        self._sealed.add(checkpoint_id)

    def mark_checkpoint_evaluated(
        self, checkpoint_id: str, *, completed_probe_ids: Sequence[str],
        expected_probe_ids: Sequence[str],
    ) -> None:
        if checkpoint_id not in self._sealed:
            raise RuntimeError("checkpoint must be sealed before evaluation")
        completed, expected = tuple(completed_probe_ids), tuple(expected_probe_ids)
        if not expected or len(completed) != len(set(completed)) or set(completed) != set(expected):
            raise RuntimeError("checkpoint probe evaluation incomplete or duplicated")
        self._evaluated.add(checkpoint_id)

    def export_state(self) -> Mapping[str, Any]:
        return {
            "schema_version": "pmb-naive-rag-core-v1-state-1.0.0",
            "user_id": self.user_id,
            "config_hash": self.config_hash,
            "units": [asdict(unit) for unit in self.units],
            "sealed_checkpoints": sorted(self._sealed),
            "evaluated_checkpoints": sorted(self._evaluated),
            "operations": {
                key: {"payload_hash": value[0], "receipt": asdict(value[1])}
                for key, value in self._operations.items()
            },
            "memory_items": [asdict(item) for item in self.list_or_export(self.user_id)],
            "accounting": self.ledger.export(),
        }

    def restore_state(self, state: Mapping[str, Any]) -> None:
        if state["user_id"] != self.user_id or state["config_hash"] != self.config_hash:
            raise PermissionError("Naive RAG checkpoint identity mismatch")
        self.units = [
            ExchangeUnit(
                memory_id=value["memory_id"], event_time=value["event_time"],
                content=value["content"], vector=tuple(value["vector"]),
                observation_index=int(value["observation_index"]), session_id=value["session_id"],
            ) for value in state["units"]
        ]
        self._sealed = set(state["sealed_checkpoints"])
        self._evaluated = set(state.get("evaluated_checkpoints", []))
        self._operations = {
            key: (value["payload_hash"], WriteReceipt(**value["receipt"]))
            for key, value in state["operations"].items()
        }
        self._restored_checkpoint = f"CP{len(self.units)}"
