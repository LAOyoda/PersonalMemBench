"""Keyless memory-only worker: receives one legal prefix, never a question CSV.

Reader construction, provider transport, prediction and gold scoring run only on
the Windows controller. Native writers (free certification only) use stdio RPC.
"""
import asyncio
import json
import os
import socket
import sys
import threading
import time
import traceback
from dataclasses import fields
from .common import ROOT, digest, file_hash
from .data import Question, HistoryPrefix, observations, validate_messages, namespace
from .native import native_factory
from .tokens import V4Tokenizer
from .memory import resolve
from .distributed_runtime import verify_deployment, resource_snapshot, admission


def decode_job(job):
    if set(job) != {'task', 'question', 'prefix', 'proof', 'run', 'mode'}:
        raise ValueError('Unexpected job fields at public boundary')
    if set(job['question']) != {x.name for x in fields(Question)}:
        raise ValueError('Question fields include private or missing data')
    q = Question(**dict(job['question'], options=tuple(job['question']['options'])))
    if any(job['task'][k] != v for k, v in q.route().items()):
        raise ValueError('Question/task route mismatch')
    proof = job['proof']
    if set(proof) != {'source_length', 'prefix_sha256', 'data_lock_sha256'}:
        raise ValueError('Unexpected history proof')
    history = job['prefix']
    validate_messages(history)
    if len(history) != slice(None, q.end_index).indices(proof['source_length'])[1] or digest(history) != proof['prefix_sha256']:
        raise ValueError('Illegal cutoff or corrupted prefix')
    if proof['data_lock_sha256'] != file_hash(ROOT/'config/data.lock.json'):
        raise ValueError('Official data manifest mismatch')
    return q, HistoryPrefix(history, q.shared_context_id, proof['source_length'], q.end_index)


async def build_memory(job, cfg, tok, factory):
    q, history = decode_job(job)
    method = job['task']['method']
    ns = namespace(cfg['data_revision'], digest(cfg), method, q, job['run'])
    port = factory(ns, method)
    started = time.perf_counter()
    try:
        n = 0
        for n, batch in enumerate(observations(history), 1):
            receipt = await resolve(port.observe(batch, n))
            await resolve(port.await_ready(receipt))
        chunks = await resolve(port.retrieve(q.question+'\n\n'+q.options_raw))
        memory = tok.pack(chunks, cfg['memory']['read_tokens'])
        return dict(memory=memory, namespace=ns, memory_evidence=port.evidence,
                    prefix_sha256=digest(history), effective_prefix_messages=len(history),
                    observation_count=n, ranked_chunks=len(chunks),
                    elapsed_seconds=time.perf_counter()-started, resources=resource_snapshot())
    finally:
        await resolve(port.close())


def main():
    wire = sys.stdout
    sys.stdout = sys.stderr
    for key in list(os.environ):
        if any(x in key.upper() for x in ('API_KEY', 'ACCESS_KEY', 'SECRET', 'AUTH_TOKEN')):
            os.environ.pop(key, None)
    os.environ.update(HF_HUB_OFFLINE='1', TRANSFORMERS_OFFLINE='1', TOKENIZERS_PARALLELISM='false',
                      OMP_NUM_THREADS='3', MKL_NUM_THREADS='3', OPENBLAS_NUM_THREADS='3')
    original = socket.socket.connect
    def local_only(sock, address):
        if not isinstance(address, tuple) or address[0] not in ('127.0.0.1', '::1', 'localhost'):
            raise RuntimeError('Worker egress blocked; all model calls belong to controller')
        return original(sock, address)
    socket.socket.connect = local_only
    def blocked(*args, **kwargs):
        raise RuntimeError('Worker direct provider connection forbidden')
    socket.socket.connect_ex = blocked
    cfg, lock = verify_deployment()
    tok = V4Tokenizer(expected_hash=cfg['tokenizer']['sha256'])
    mutex = threading.Lock()
    active = [None]
    def send(value):
        with mutex:
            wire.write(json.dumps(value, ensure_ascii=False)+'\n')
            wire.flush()
    def receive():
        line = sys.stdin.readline()
        if not line:
            raise EOFError('SSH/controller pipe closed')
        return json.loads(line)
    def beat():
        while True:
            time.sleep(5)
            if active[0]:
                send({'type': 'heartbeat', 'resources': resource_snapshot()})
    threading.Thread(target=beat, daemon=True).start()
    def complete(op, request):
        if not active[0] or active[0]['mode'] != 'OFFLINE_NATIVE_CERTIFICATION':
            raise RuntimeError('Baseline workers have no Writer permission')
        send({'type': 'writer', 'op': op, 'request': request})
        reply = receive()
        if reply.get('type') != 'writer_result':
            raise RuntimeError('Controller rejected writer')
        return reply['result']
    factory = None
    send({'type': 'ready', 'config_sha256': digest(cfg), 'deployment_sha256': file_hash(ROOT/'config/deployment.lock.json'),
          'resources': resource_snapshot(), 'python': sys.version, 'provider_credentials_present': False})
    while True:
        try:
            job = receive()
        except EOFError:
            return
        if job is None:
            return
        active[0] = job
        try:
            admission(resource_snapshot(), cfg)
            if factory is None:
                factory = native_factory(ROOT/'runs'/job['run']/'stores', cfg, complete)
            result = asyncio.run(build_memory(job, cfg, tok, factory))
            send({'type': 'memory', 'result': result})
        except BaseException as exc:
            send({'type': 'error', 'error': str(exc), 'traceback': traceback.format_exc()})
        finally:
            active[0] = None


if __name__ == '__main__':
    main()
