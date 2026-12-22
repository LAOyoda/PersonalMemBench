from __future__ import annotations

import hashlib
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

from personalmembench.core_memory.accounting import AccountingEvent, AccountingLedger
from personalmembench.core_memory.interface import CoreMemorySystem
from personalmembench.core_memory.manifests import canonical_json_hash
from personalmembench.core_memory.models import MemoryItem, RetrievalResult, WriteReceipt, messages_to_exchange
from personalmembench.core_memory.serialization import serialize_memory_items

from personalmembench.amem_sys.provenance import ProvenanceRegistry
from personalmembench.amem_sys.runtime import AMemBackend
from personalmembench.amem_sys.sidecar_protocol import canonical_hash, operation_id, validate_observation_metadata


METHOD_ID = "CORE_CONTROLLED/amem_sys_v1"
OFFICIAL_RETRIEVAL_API = "AgenticMemorySystem.search_agentic"
OFFICIAL_RETRIEVAL_K = 5


def logical_user_id(dataset_hash: str, trajectory_id: str, variant: str) -> str:
    return canonical_hash({
        "dataset_hash": dataset_hash,
        "trajectory_id": trajectory_id,
        "variant": variant,
    })


def _parse_event_time(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("event_time must include a timezone")
    return parsed.astimezone(timezone.utc)


def _native_timestamp(value: str) -> str:
    return _parse_event_time(value).strftime("%Y%m%d%H%M")


class AMemCoreAdapter(CoreMemorySystem):
    def __init__(
        self, *, user_id: str, dataset_hash: str, trajectory_id: str, variant: str,
        work_dir: Path, backend: AMemBackend, config_hash: str,
        ledger: AccountingLedger | None = None,
    ) -> None:
        expected = logical_user_id(dataset_hash, trajectory_id, variant)
        if user_id != expected:
            raise ValueError("logical user identity does not match dataset/trajectory/variant")
        self.user_id = user_id
        self.dataset_hash = dataset_hash
        self.trajectory_id = trajectory_id
        self.variant = variant
        self.work_dir = work_dir.resolve()
        if self.work_dir.exists() and any(self.work_dir.iterdir()):
            raise ValueError("fresh sidecar work directory must be empty")
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.backend = backend
        self.config_hash = config_hash
        self.ledger = ledger or AccountingLedger()
        self.provenance = ProvenanceRegistry()
        self._operations: dict[str, dict[str, Any]] = {}
        self._receipts: dict[str, WriteReceipt] = {}
        self._sealed_checkpoints: set[str] = set()
        self._evaluated_checkpoints: set[str] = set()
        self._restored_checkpoint: str | None = None
        self._max_observation_index = 0

    def _require_user(self, user_id: str) -> None:
        if user_id != self.user_id:
            raise PermissionError("cross-user adapter access rejected")

    def observe(
        self, user_id: str, session_id: str, messages: Sequence[Mapping[str, str]],
        event_time: str, metadata: Mapping[str, Any],
    ) -> WriteReceipt:
        self._require_user(user_id)
        validate_observation_metadata(metadata)
        if metadata["trajectory_id"] != self.trajectory_id or metadata["variant"] != self.variant:
            raise PermissionError("observation routed to wrong logical user")
        observation_index = int(metadata["observation_index"])
        source_event_id = str(metadata["source_event_id"])
        parsed_time = _parse_event_time(event_time)
        op_id = operation_id(
            user_id=user_id, session_id=session_id, source_event_id=source_event_id,
            observation_index=observation_index, config_hash=self.config_hash,
        )
        content = messages_to_exchange(messages)
        payload_hash = canonical_hash({
            "user_id": user_id, "session_id": session_id, "messages": list(messages),
            "event_time": event_time, "metadata": dict(metadata),
        })
        existing = self._operations.get(op_id)
        if existing is not None:
            if existing["payload_hash"] != payload_hash:
                raise ValueError("conflicting payload for existing operation_id")
            return self._receipts[op_id]
        if observation_index != self._max_observation_index + 1:
            raise ValueError("observations must be strictly online and contiguous")
        memory_id = hashlib.sha256(f"{METHOD_ID}:{op_id}".encode("utf-8")).hexdigest()
        before = self.backend.export_notes()
        returned_id = self.backend.add_note(
            content, time=_native_timestamp(event_time), memory_id=memory_id,
        )
        if returned_id != memory_id:
            raise RuntimeError("upstream returned unexpected memory_id")
        after = self.backend.export_notes()
        if memory_id not in after:
            raise RuntimeError("upstream write did not produce the expected note")
        self.provenance.register_created(
            memory_id=memory_id, source_event_id=source_event_id,
            event_time=parsed_time.isoformat().replace("+00:00", "Z"),
            owner_user_id=user_id, session_id=session_id,
        )
        evolved_ids = self.provenance.record_evolution(
            before=before, after=after, new_memory_id=memory_id,
            source_event_id=source_event_id,
            event_time=parsed_time.isoformat().replace("+00:00", "Z"),
        )
        self._max_observation_index = observation_index
        self._operations[op_id] = {
            "payload_hash": payload_hash, "source_event_id": source_event_id,
            "observation_index": observation_index, "evolved_memory_ids": list(evolved_ids),
        }
        state_hash = canonical_json_hash({
            "notes": after, "provenance": self.provenance.export(),
            "operations": self._operations,
        })
        receipt = WriteReceipt(
            user_id=user_id, operation_id=op_id, memory_id=memory_id,
            status="ready", attempts=1, state_hash=state_hash,
        )
        self._receipts[op_id] = receipt
        self.ledger.record(AccountingEvent(
            component="lifecycle", operation_id=op_id,
            metadata={"action": "observe", "evolved_memory_ids": list(evolved_ids)},
        ))
        return receipt

    def await_ready(self, user_id: str, write_receipt: WriteReceipt) -> WriteReceipt:
        self._require_user(user_id)
        if write_receipt.user_id != user_id:
            raise PermissionError("receipt belongs to another user")
        stored = self._receipts.get(write_receipt.operation_id)
        if stored != write_receipt or stored.status != "ready":
            raise RuntimeError("write receipt is not committed and ready")
        return stored

    def operation_trace(self, user_id: str, operation_id: str) -> Mapping[str, Any]:
        self._require_user(user_id)
        if operation_id not in self._operations:
            raise KeyError("unknown operation_id")
        return dict(self._operations[operation_id])

    def _memory_item(self, raw: Mapping[str, Any], rank: int | None = None) -> MemoryItem:
        memory_id = str(raw["id"])
        self.provenance.assert_owner(memory_id, self.user_id)
        return MemoryItem(
            memory_id=memory_id,
            event_time=self.provenance.canonical_event_time(memory_id),
            content=str(raw.get("content", "")),
            context=str(raw.get("context", "")),
            keywords=tuple(raw.get("keywords") or ()),
            tags=tuple(raw.get("tags") or ()),
            score=float(raw["score"]) if raw.get("score") is not None else None,
            score_semantics="chroma_distance" if raw.get("score") is not None else None,
            retrieval_rank=rank,
            is_neighbor=bool(raw.get("is_neighbor", False)),
            raw_payload=dict(raw),
        )

    def retrieve(
        self, user_id: str, query: str, top_k: int = OFFICIAL_RETRIEVAL_K,
        as_of: str | None = None, token_budget: int = 1024,
    ) -> RetrievalResult:
        self._require_user(user_id)
        if top_k != OFFICIAL_RETRIEVAL_K:
            raise ValueError("amem_sys_v1 freezes official search_agentic k=5")
        if as_of not in (None, "current", self._restored_checkpoint):
            raise ValueError("Core v1 supports only current or an exactly restored checkpoint")
        raw_items, upstream_trace = self.backend.search_agentic_with_trace(query, top_k)
        items = tuple(self._memory_item(raw, rank=index) for index, raw in enumerate(raw_items, 1))
        serialized = serialize_memory_items(items, token_budget=token_budget)
        trace = {
            **upstream_trace,
            "retrieval_api": OFFICIAL_RETRIEVAL_API,
            "score_semantics": "chroma_distance_lower_is_better",
            "accepted_ids": list(serialized.accepted_ids),
            "dropped_ids": list(serialized.dropped_ids),
            "presentation_ids": list(serialized.presentation_ids),
            "serialized_memory_sha256": serialized.sha256,
        }
        self.ledger.record(AccountingEvent(
            component="retrieval", operation_id=hashlib.sha256(query.encode("utf-8")).hexdigest(),
            metadata={"requested_k": top_k, "returned": len(items)},
        ))
        self.ledger.record(AccountingEvent(
            component="serialization", operation_id=serialized.sha256,
            metadata={"tokens_before": serialized.tokens_before_budget,
                      "tokens_after": serialized.tokens_after_budget},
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
        self._require_user(user_id)
        notes = self.backend.export_notes()
        return tuple(
            self._memory_item(notes[memory_id]) for memory_id in sorted(notes)
            if memory_id in self.provenance.records
        )

    def delete(
        self, user_id: str, memory_id: str | None = None,
        scope: Mapping[str, Any] | None = None,
    ) -> tuple[str, ...]:
        self._require_user(user_id)
        if (memory_id is None) == (scope is None):
            raise ValueError("provide exactly one of memory_id or scope")
        targets: list[str] = []
        if memory_id is not None:
            self.provenance.assert_owner(memory_id, user_id)
            targets = [memory_id]
        else:
            assert scope is not None
            if set(scope) - {"session_id", "before_event_time", "all"}:
                raise ValueError("unsupported delete scope")
            for candidate, record in self.provenance.records.items():
                if scope.get("all") is True:
                    targets.append(candidate)
                elif "session_id" in scope and record.session_id == scope["session_id"]:
                    targets.append(candidate)
                elif "before_event_time" in scope and self.provenance.canonical_event_time(candidate) < scope["before_event_time"]:
                    targets.append(candidate)
        deleted: list[str] = []
        for target in sorted(set(targets)):
            self.provenance.assert_owner(target, user_id)
            if self.backend.delete(target):
                self.backend.remove_links_to(target)
                self.provenance.delete(target)
                deleted.append(target)
        notes = self.backend.export_notes()
        dangling = sorted(
            (note_id, link) for note_id, note in notes.items()
            for link in note.get("links", []) if link not in notes
        )
        if dangling:
            raise RuntimeError(f"dangling links after administrative delete: {dangling}")
        return tuple(deleted)

    def reset(self, user_id: str) -> None:
        self._require_user(user_id)
        self.backend.reset()
        self.provenance = ProvenanceRegistry()
        self._operations.clear()
        self._receipts.clear()
        self._sealed_checkpoints.clear()
        self._evaluated_checkpoints.clear()
        self._restored_checkpoint = None
        self._max_observation_index = 0

    def mark_checkpoint_sealed(self, checkpoint_id: str) -> None:
        expected_index = {"CP20": 20, "CP80": 80}.get(checkpoint_id)
        if expected_index is None:
            raise ValueError("only CP20 and CP80 are valid Core v1 checkpoints")
        if self._max_observation_index != expected_index:
            raise RuntimeError(f"{checkpoint_id} cannot be sealed at event {self._max_observation_index}")
        self._sealed_checkpoints.add(checkpoint_id)

    def mark_checkpoint_evaluated(
        self, checkpoint_id: str, *, completed_probe_ids: Sequence[str],
        expected_probe_ids: Sequence[str],
    ) -> None:
        if checkpoint_id not in self._sealed_checkpoints:
            raise RuntimeError("checkpoint must be sealed before evaluation can be committed")
        completed = tuple(completed_probe_ids)
        expected = tuple(expected_probe_ids)
        if not expected or len(completed) != len(set(completed)) or set(completed) != set(expected):
            raise RuntimeError("checkpoint probe evaluation is incomplete or duplicated")
        self._evaluated_checkpoints.add(checkpoint_id)

    def export_state(self) -> Mapping[str, Any]:
        return {
            "schema_version": "pmb-amem-adapter-state-1.0.0",
            "method_id": METHOD_ID,
            "user": {
                "user_id": self.user_id, "dataset_hash": self.dataset_hash,
                "trajectory_id": self.trajectory_id, "variant": self.variant,
            },
            "config_hash": self.config_hash,
            "max_observation_index": self._max_observation_index,
            "sealed_checkpoints": sorted(self._sealed_checkpoints),
            "evaluated_checkpoints": sorted(self._evaluated_checkpoints),
            "operations": self._operations,
            "receipts": {key: asdict(value) for key, value in self._receipts.items()},
            "provenance": self.provenance.export(),
            "backend_state": self.backend.export_state(),
            "memory_items": [asdict(item) for item in self.list_or_export(self.user_id)],
            "accounting": self.ledger.export(),
        }

    def restore_state(self, state: Mapping[str, Any]) -> None:
        user = state["user"]
        if user != {
            "user_id": self.user_id, "dataset_hash": self.dataset_hash,
            "trajectory_id": self.trajectory_id, "variant": self.variant,
        }:
            raise PermissionError("checkpoint belongs to another logical user")
        if state["config_hash"] != self.config_hash:
            raise ValueError("checkpoint config hash mismatch")
        before_calls = self.backend.llm_calls
        self.backend.restore_state(state["backend_state"])
        if self.backend.llm_calls != before_calls:
            raise RuntimeError("checkpoint restore invoked construction/evolution LLM")
        self.provenance = ProvenanceRegistry.from_export(state["provenance"])
        self._operations = {key: dict(value) for key, value in state["operations"].items()}
        self._receipts = {key: WriteReceipt(**value) for key, value in state["receipts"].items()}
        self._max_observation_index = int(state["max_observation_index"])
        self._sealed_checkpoints = set(state["sealed_checkpoints"])
        self._evaluated_checkpoints = set(state.get("evaluated_checkpoints", []))
        self._restored_checkpoint = f"CP{self._max_observation_index}"
        self.ledger.restore(state["accounting"])
