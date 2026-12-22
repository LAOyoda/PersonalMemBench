"""Review excerpts. Deployment globals, run records and entry points omitted."""

import sys,os,json,hashlib,types,asyncio,traceback,contextlib,shutil,ast,uuid

from pathlib import Path

def encoded(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)

def sha(x):return hashlib.sha256(encoded(x).encode()).hexdigest()

class Halt(BaseException):pass

class Format(BaseException):pass

def emit(data):
    channel.write(encoded(data)+'\n');channel.flush()

def receive():
    msg=sys.stdin.readline()
    if not msg:raise Halt()
    return json.loads(msg)

def ask(op,msg,t,turn,cap=None):
    global i,where
    i+=1;where=op
    emit(dict(seq=i,op=op,attempt=attempt,messages=msg,temp=t,turn=turn,store=state,cap=cap))
    x=receive()
    if x['seq']!=i:raise Halt()
    return x['text']

def finish(chunks):
    emit(dict(op='reader',seq=i+1,chunks=chunks,store=state,temp=0,turn=len(data['events'])))

def simple():
    global state,where
    from pmbench.common import digest
    import torch
    torch.set_num_threads(1)
    V=N/'vendor'
    sys.path.insert(0,str(N/'p0_fts'))
    for name in ('simplemem','simplemem.core','simplemem.core.models','simplemem.core.utils','simplemem.core.database'):
        mod=types.ModuleType(name);mod.__path__=[str(V.joinpath(*name.split('.')))];sys.modules[name]=mod
    if 'openai' not in sys.modules:
        mod=types.ModuleType('openai');mod.__spec__=__import__('importlib').machinery.ModuleSpec('openai',None);mod.OpenAI=None;sys.modules['openai']=mod
    from simplemem.core.database.vector_store import VectorStore
    from simplemem.core.memory_builder import MemoryBuilder
    from simplemem.core.models.memory_entry import Dialogue,MemoryEntry
    from simplemem.core.hybrid_retriever import HybridRetriever
    from simplemem.core.utils.llm_client import LLMClient
    from personalmembench.core_baselines.naive_rag_core_v1 import MiniLMEmbedder
    class Emb:
        dimension=384
        def __init__(self):
            lock=R/'experiments/personamem_v1/config/embedding.lock.json'
            self.model=MiniLMEmbedder(model_path=P/json.loads(lock.read_text())['local_path'],manifest_path=lock,device='cpu').model
            self.model.to('cpu')
        def encode_documents(self,x):return self.model.encode(x,normalize_embeddings=True)
        def encode_single(self,x,is_query=False):return self.encode_documents([x])[0]
    embed=Emb()
    st=VectorStore(db_path=str(Path.cwd()/'lance'),embedding_model=embed,table_name='memory_entries')
    allowed={'_analyze_information_requirements':'required_info','_generate_targeted_queries':'queries','_analyze_query':'keywords','_analyze_information_completeness':'assessment','_generate_missing_info_queries':'targeted_queries'}
    def freeze():
        global state
        state={'facts':[x.model_dump(mode='json') for x in st.get_all_entries()]}
    class Client(LLMClient):
        # Never initialize the SDK. Only the pinned native parser runs locally.
        def __init__(self):pass
        def chat_completion(self,messages,temperature=0.2,response_format=None,**kwargs):
            global attempt
            caller=sys._getframe(1)
            op=caller.f_code.co_name
            if response_format or kwargs or not (op.startswith('_generate_memory_entries') or op in allowed):raise Halt()
            attempt=caller.f_locals.get('attempt',0)
            if type(attempt)!=int or not 0<=attempt<3:raise Halt()
            if attempt and (caller.f_locals.get('max_retries')!=3 or op not in ('_generate_memory_entries','_analyze_query')):raise Halt()
            try:freeze()
            except Exception as exc:raise Halt() from exc
            try:return ask(op,messages,temperature,len(state['facts']))
            except Exception as exc:raise Halt() from exc
    # Infrastructure UUIDs are isolated from model text and stable across an offline resume.
    import simplemem.core.models.memory_entry as me
    class Ids:
        count=0
        @classmethod
        def uuid4(cls):
            cls.count+=1
            return uuid.UUID(sha([data['ns'],cls.count])[:32],version=4)
    me.uuid=Ids
    client=Client()
    b=MemoryBuilder(client,st,enable_parallel_processing=False)
    hist=[Dialogue(dialogue_id=k,speaker=x['role'],content=x['content']) for k,x in enumerate(data['history'])]
    b.add_dialogues(hist);b.process_remaining()
    freeze()
    if state['facts']:
        st.backend._fts_initialized=False
        st.backend._init_fts_index()
        if not st.backend._fts_initialized:raise RuntimeError('fts')
    ret=HybridRetriever(client,st,enable_parallel_retrieval=False)
    hits=ret.retrieve(data['query'])
    freeze()
    finish([h.lossless_restatement for h in hits])

def amem():
    global state,where
    from pmbench.common import read
    from pmbench.native import native_factory
    cfg=read(P/'experiments/personamem_v1/config/experiment.json')
    cfg['memory']['model']=cfg['reader']['model']=data['model']
    seen=set()
    def complete(op,r):
        if op in seen or r['model']!=data['model'] or r['temperature']!=0 or r['max_tokens']!=1024 or r['response_format']!={'type':'json_object'} or r['top_p']!=1 or r['stream'] or r['thinking']!={'type':'disabled'}:raise Halt()
        # Old adapter builds a uniform local template. Bind budget before yielding to the gateway.
        seen.add(op)
        cap={'construction':1024,'evolution':4096}[op.split('/')[-2]]
        r=dict(r,max_tokens=cap)
        s=ask(op,r['messages'],r['temperature'],turn,r['max_tokens'])
        return {'content':s}
    sync=asyncio.run
    ns='pmv1_'+data['ns'][:40]
    a=native_factory(Path.cwd(),cfg,complete)(ns,'amem')
    try:
        for turn,msg in enumerate(data['events'],1):
            where='observe'
            try:
                ticket=sync(a.observe(msg,turn))
                sync(a.await_ready(ticket))
            except Exception as e:
                if a.controller.terminal_failures:raise Format() from e
                raise
            state=json.loads(encoded(a.adapter.export_state()))
            if len(state['backend_state']['notes'])!=turn:raise RuntimeError('count')
        chunks=sync(a.retrieve(data['query']))
        finish(chunks)
    finally:sync(a.close())
