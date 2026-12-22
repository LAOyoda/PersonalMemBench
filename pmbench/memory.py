"""Per-question stores. Real adapters and fixtures are explicitly distinct."""
from __future__ import annotations
import copy
import inspect
from datetime import datetime, timedelta, timezone
from .common import digest

async def resolve(value):
    return await value if inspect.isawaitable(value) else value

def event_time(index):
    # Ordinal clock, not a claimed timestamp from PersonaMem.
    return (datetime(2025, 1, 1, tzinfo=timezone.utc) + timedelta(minutes=index)).isoformat().replace("+00:00", "Z")

def text(messages):
    return "\n".join(m["role"] + ": " + m["content"] for m in messages)

class FixtureMemory:
    evidence = "INTERFACE_FIXTURE_NOT_NATIVE"
    def __init__(self, namespace, method="fixture"):
        self.namespace, self.method, self.rows = namespace, method, []
        self.ready = 0
    async def observe(self, messages, index):
        if index != len(self.rows) + 1:
            raise ValueError("Noncontiguous writes")
        self.rows.append(copy.deepcopy(messages))
        return (self.namespace, index)
    async def await_ready(self, receipt):
        if receipt != (self.namespace, len(self.rows)):
            raise ValueError("Foreign write receipt")
        self.ready = receipt[1]
    async def retrieve(self, query):
        if self.ready != len(self.rows):
            raise ValueError("Unfinished asynchronous write")
        return [text(row) for row in reversed(self.rows)]
    async def close(self):
        pass

class BaselineMemory(FixtureMemory):
    evidence = "NATIVE_BASELINE_NO_LLM_WRITER"
    async def retrieve(self, query):
        if self.method == "no_memory":
            return []
        if self.method == "full_history":
            return [text(row) for row in self.rows]
        if self.method == "recent_window":
            return [text(row) for row in reversed(self.rows)]
        raise ValueError("Unknown baseline")

class ExistingCoreBridge:
    """Use raw existing Core adapters, never their CP20/CP80 task runners."""
    evidence = "EXISTING_CORE_ADAPTER"
    def __init__(self, adapter, method):
        self.adapter, self.method = adapter, method
        self.namespace = adapter.user_id
        self.index, self.ready = 0, 0
    async def observe(self, messages, index):
        if index != self.index + 1:
            raise ValueError("Noncontiguous writes")
        messages = [{"role": "user", "content": "[historical system message]\n" + m["content"]} if m["role"] == "system" else dict(m) for m in messages]
        metadata = {"source_event_id": self.namespace + "/event_" + str(index), "observation_index": index}
        if self.method == "amem":
            metadata.update(trajectory_id=self.adapter.trajectory_id, variant=self.adapter.variant)
        receipt = await resolve(self.adapter.observe(self.namespace, "official_history", messages, event_time(index), metadata))
        self.index = index
        return receipt
    async def await_ready(self, receipt):
        result = await resolve(self.adapter.await_ready(self.namespace, receipt))
        if getattr(result, "status", "ready") != "ready":
            raise RuntimeError("Writer has not completed")
        self.ready = self.index
    async def retrieve(self, query):
        if self.ready != self.index:
            raise RuntimeError("Pending memory write")
        k = 5 if self.method == "amem" else 20
        result = await resolve(self.adapter.retrieve(self.namespace, query, top_k=k,
                    as_of="current" if self.method == "amem" else event_time(self.index), token_budget=2**31))
        if result.user_id != self.namespace:
            raise PermissionError("Foreign retrieval")
        chunks = []
        for item in result.items:
            if item.event_time and item.event_time > event_time(self.index):
                raise ValueError("Future memory")
            for key in ("user_id", "owner_user_id", "group_id"):
                if key in item.raw_payload and item.raw_payload[key] != self.namespace:
                    raise PermissionError("Cross-user memory")
            # New tokenizer budget applies to raw ranked items, before legacy truncation.
            chunks.append("\n".join(["event_time: " + item.event_time, item.content, item.context,
                                      "keywords: " + ", ".join(item.keywords), "tags: " + ", ".join(item.tags)]))
        return chunks
    async def close(self):
        fn = getattr(self.adapter, "close", None)
        if fn:
            await resolve(fn())

class DenseRag(FixtureMemory):
    evidence = "LOCAL_MINILM_DENSE_RAG"
    def __init__(self, namespace, embedder):
        super().__init__(namespace, "naive_rag")
        self.embedder, self.chunks, self.vectors = embedder, [], []
    async def observe(self, messages, index):
        receipt = await super().observe(messages, index)
        # Use the embedding model's actual tokenizer; avoid silent 256-token truncation.
        tokenizer = self.embedder.model.tokenizer
        encoded = tokenizer(text(messages), add_special_tokens=False, return_offsets_mapping=True)
        offsets = encoded["offset_mapping"]
        source = text(messages)
        chunks = [source[offsets[i][0]:offsets[min(i+239,len(offsets)-1)][1]] for i in range(0, len(offsets), 240)]
        self.chunks.extend(chunks)
        self.vectors.extend(self.embedder.encode(chunks) if chunks else [])
        return receipt
    async def retrieve(self, query):
        if self.ready != len(self.rows):
            raise RuntimeError("Pending write")
        from personalmembench.core_baselines.naive_rag_core_v1 import _cosine
        v = self.embedder.encode([query])[0]
        rank = sorted(range(len(self.chunks)), key=lambda i: (-_cosine(v, self.vectors[i]), i))[:80]
        return [self.chunks[i] for i in rank]

class RollingSummary(FixtureMemory):
    evidence = "UNIFIED_V4_ROLLING_SUMMARY"
    def __init__(self, namespace, complete, config, tokenizer):
        super().__init__(namespace, "rolling_summary")
        self.complete, self.config, self.tokenizer, self.summary = complete, config, tokenizer, ""
    async def observe(self, messages, index):
        request = dict(self.config["reader"]["sampling"])
        request.update(model=self.config["reader"]["model"], max_tokens=1024, stream=False, messages=[
            {"role":"system", "content":"Update the user's historical memory summary from the prior summary and next conversation. Preserve preferences, changes, reasons and chronology. Return only the updated summary."},
            {"role":"user", "content":"Prior summary:\n"+self.summary+"\nNext conversation:\n"+text(messages)}])
        value = await resolve(self.complete(self.namespace+f"/summary/{index}", request))
        self.summary = self.tokenizer.prefix(value["content"], 1024)
        return await super().observe(messages, index)
    async def retrieve(self, query):
        if self.ready != len(self.rows):
            raise RuntimeError("Pending summary write")
        return [self.summary]
