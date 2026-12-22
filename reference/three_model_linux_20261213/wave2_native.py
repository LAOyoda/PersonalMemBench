"""Review excerpts. Deployment globals, run records and entry points omitted."""

import json

import os

import zlib

from contextlib import closing

from pathlib import Path

from tempfile import TemporaryDirectory

import sys,os,sqlite3,time,base64,contextlib

from pathlib import Path

from protocol import offline, Corpus, canonical, digest, hashbytes, local_result, must

def task_key(r):return r['p'],r['m'],r['q']

def instrument(obj,names,emb=False):
    for name in names:
        old=getattr(obj,name,None)
        if not callable(old):continue
        def timed(*args,_f=old,_n=name,**kwargs):
            t=time.monotonic()
            if emb:
                metrics['embedding_calls']+=1
                vals=args[0] if args else kwargs.get('texts',[])
                metrics['vectors']+=len(vals) if _n=='embed_batch' else 1
            else:metrics['db_operations']+=1
            try:return _f(*args,**kwargs)
            finally:metrics['embedding_s' if emb else 'db_s']+=time.monotonic()-t
        setattr(obj,name,timed)

def track(backend):
    instrument(backend.embedding_model,['embed','embed_batch'],True)
    instrument(backend.db,['add_history','batch_add_history','get_history','get_all','get_memories','get_memory','reset'])
    instrument(backend.vector_store,['insert','search','list','get','update','delete','search_batch'])

from pmbench.native import NativeCorePort

from personalmembench.core_memory.manifests import load_manifest, verify_file_manifest

from personalmembench.formal_dev.native_state_recovery import Mem0Snapshot

from personalmembench.formal_stream_mem0_v1.native import (
    FIXTURE_MODEL, MemoryController, Mem0CoreAdapter, Mem0RuntimeConfig, make_backend,
)

class NextWriter(BaseException):
    """Stop preview before the LLM call, including inside Mem0's Exception handlers."""
    def __init__(self, wire):
        self.wire = wire

class NativeMem0:
    def __init__(self):
        self.source = Path(os.environ.get('PMB_WAVE2_MEM0_SOURCE',ROOT/'third_party/mem0_oss_v2_0_8')).resolve()
        lock = load_manifest(ROOT/'experiments/personamem_v1/config/embedding.lock.json')
        self.embedding = ROOT/lock['local_path']
        if not self.embedding.is_dir():
            self.embedding = self.source.parents[1]/lock['local_path']
        verify_file_manifest(self.embedding,lock['files'])
        self.applied = 0

    def build(self,gateway,task):
        ns,seq = task['ns'],task['seq']
        k = task_key(task)
        must(k[:2]==('kimi','mem0_oss'),'foreign native route')
        events = gateway.c.events(k)
        must(task['n']==len(events) and 0<=seq<=len(events),'cursor exceeds legal history')
        with closing(gateway.connect()) as db:
            db.execute('begin')
            gateway.previous(db,task)
            saved = db.execute('select * from wave2_native where ns=?',(ns,)).fetchone()
            loaded_seq = saved['seq'] if saved else 0
            must(0<=loaded_seq<=seq<=loaded_seq+1,'unexplained native cursor gap')
            op = db.execute('select * from ops where ns=? and seq=?',(ns,seq)).fetchone() if seq else None
            if saved:
                raw = zlib.decompress(saved['state'])
                base = db.execute('select cp_sha,state from ops where ns=? and seq=?',(ns,loaded_seq)).fetchone()
                must(base and tuple(base)==(saved['source_proof'],'SETTLED') and
                     saved['state_sha']==digest([ns,task['cfg'],loaded_seq,saved['source_proof'],hashbytes(raw)]),
                     'MEM0_SNAPSHOT_BINDING')
        replay = op if loaded_seq<seq else None
        previews = 0
        applied = 0

        def complete(operation,payload,input_hash,parser):
            nonlocal replay,previews,applied
            wire = gateway.bound_wire(task,'writer',payload['messages'])
            must(payload['max_tokens']==wire['max_output_tokens'] and
                 payload['response_format']=={'type':'json_object'},'MEM0_NATIVE_WRITER_CONFIG')
            if replay is not None:
                must(replay['state']=='SETTLED' and replay['role']=='writer' and replay['cp_sha']==task['proof']
                     and digest(wire)==replay['req_sha'] and replay['raw'] is not None,
                     'MEM0_WRITER_REPLAY_BINDING')
                text = task['cp']
                parser(text)
                replay = None
                applied += 1
                return text, True
            previews += 1
            raise NextWriter(wire)

        # Each build starts in an isolated store. A crash can leave scratch, but
        # cannot change the saved database snapshot or cause another paid POST.
        with TemporaryDirectory(prefix='wave2-native-') as folder:
            controller = MemoryController(complete,None)
            runtime = Mem0RuntimeConfig(storage_root=Path(folder),embedding_model_path=self.embedding,
                    collection_name=ns,memory_model=FIXTURE_MODEL,memory_model_version='WAVE2_OFFLINE_NATIVE',
                    memory_max_tokens=1024,retrieve_k=20,token_budget=1024)
            backend = make_backend(runtime,controller,self.source)
            track(backend)
            port = NativeCorePort(Mem0CoreAdapter(user_id=ns,runtime=runtime,backend=backend),'mem0_oss')
            port.controller = controller
            try:
                codec = Mem0Snapshot(port.adapter)
                if saved:
                    codec.restore(json.loads(raw))
                    port.index = port.ready = loaded_seq
                if loaded_seq<seq:
                    try:
                        receipt = local_result(port.observe(events[loaded_seq],seq))
                    except NextWriter as exc:
                        raise ValueError('additional Writer not certified for event') from exc
                    local_result(port.await_ready(receipt))
                    must(replay is None and applied==1 and port.ready==seq,'MEM0_RECEIPT_NOT_APPLIED')
                    trace = port.adapter._operation_traces[-1]
                    items = port.adapter.list_or_export(ns)
                    memory_ids = {item.memory_id for item in items}
                    history_ids = {r[0] for r in backend.db.connection.execute(
                        "select memory_id from history where event='ADD'")}
                    must(set(trace['memory_ids'])<=memory_ids and set(trace['memory_ids'])<=history_ids,
                         'MEM0_WRITE_NOT_PERSISTED')
                    expected = {item['text'] for item in controller.extracted if item['text']}
                    must(expected<={item.content for item in items},'MEM0_EXTRACTION_NOT_PERSISTED')
                    metrics.update(facts=len(controller.extracted),persisted=len(items))
                    self.save(gateway,task,codec.export())
                    self.applied += 1
                if seq==len(events):
                    q = gateway.c.questions[k[2]]
                    chunks = local_result(port.retrieve(q.question+'\n\n'+q.options_raw))
                    return gateway.c.reader(k,chunks,gateway.c.meta[k[2]]['visible_history_sha256'])[0]
                try:
                    local_result(port.observe(events[seq],seq+1))
                except NextWriter as request:
                    must(previews==1,'MEM0_PREVIEW_COUNT')
                    return request.wire
                raise ValueError('no native Writer call for observation')
            finally:
                local_result(port.close())


    @staticmethod
    def save(gateway,task,state):
        raw=canonical(state).encode()
        gateway.result['saved']=dict(state=base64.b64encode(zlib.compress(raw,1)).decode(),
             state_sha=digest([task['ns'],task['cfg'],task['seq'],task['proof'],hashbytes(raw)]))

class Data:
    def __init__(self,payload):
        self.c=Corpus()
        self.payload=payload
        self.result={}
    def bound_wire(self,r,role,messages):
        w=self.c.wire(task_key(r),dict(messages=messages,max_tokens=1024))
        w['text']={'format':{'type':'json_object'}}
        return w
    def previous(self,db,t):
        must(t['q']=='REDACTED_ID' and t['p']=='kimi' and t['n']==51,'scope')
    def connect(self):
        db=sqlite3.connect(':memory:');db.row_factory=sqlite3.Row
        db.execute('create table wave2_native(ns,seq,source_proof,state,state_sha)')
        db.execute('create table ops(ns,seq,state,role,cp_sha,req_sha,raw)')
        s=self.payload['saved'];o=self.payload['op'];j=self.payload['job']
        if s:
            db.execute('insert into wave2_native values(?,?,?,?,?)',(s['ns'],s['seq'],s['source_proof'],base64.b64decode(s['state']),s['state_sha']))
            if not o or s['seq']!=o['seq']:db.execute("insert into ops values(?,?,'SETTLED','writer',?,null,null)",(s['ns'],s['seq'],s['source_proof']))
        if o:
            db.execute("insert into ops values(?,?,?,?,?,?,1)",(j['id'],o['seq'],o['state'],o['role'],o['cp_sha'],o['req_sha']))
        db.commit()
        return db
