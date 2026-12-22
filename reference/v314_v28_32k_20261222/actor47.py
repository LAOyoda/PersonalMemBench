"""Review excerpts. Deployment globals, run records and entry points omitted."""

import time

def timed47(tag,fn,*args):
 t=time.monotonic_ns()
 try:return fn(*args)
 finally:print('STAGE47',tag,time.monotonic_ns()-t,flush=True)

import os,sys,json,hashlib,base64,threading,traceback,shutil,contextlib,subprocess

from pathlib import Path

def H(v):return hashlib.sha256(json.dumps(v,sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()

def rpc(kind,**data):
 with serial:
  msg=dict(kind=kind,**data);k=H(msg)
  tx.write(json.dumps([k,msg])+'\n');tx.flush()
  line=rx.readline()
  if not line:raise EOFError()
  ack,r=json.loads(line);assert ack==k
  return r

def record(state,blob=None):
 k=H(state);raw=json.dumps(state,ensure_ascii=False,allow_nan=False).encode()
 (D/'out24').write_bytes(raw)
 if blob:(D/'dump24').write_bytes(blob)
 return rpc('seal',cold=k,image=k,blob=hashlib.sha256(blob).hexdigest() if blob else None)

def restored(a):
 if not a.get('prior'):return None
 doc=json.loads((D/'in24').read_bytes())
 assert H(doc)==a['prior'] and doc['namespace']==ns
 return doc

def next_action():return rpc('next')

def graphiti():
 sys.path.insert(0,str(O/'graph'))
 import native211 as n,adapter,service
 with service.owned_neo4j(D/'db',n.port)as uri,n.owned_actor(D,ns):
  emb=service.frozen_embedding()
  def load():return adapter.Adapter(ns,D/'store',n.deny_llm,embedding=emb,uri=uri)
  a=load()
  try:
   while True:
    req=next_action()
    if not req:return
    doc=restored(req)
    if doc is not None and H(a.export())!=H(doc):
     a.restore(doc);adapter.save_checked(a.root/'committed.json',doc)
    p=a.export();assert doc is not None or not p['events']
    prior=H(p)
    if req['kind']=='read':
     assert a.turn==req['index']
     x=a.retrieve(req['query']);a.close();a=load();n.dbcheck(a)
     y=a.retrieve(req['query']);assert H(a.export())==prior and x==y
     rpc('rank',rows=x,cold=y,image=prior)
     continue
    if req['kind']=='init':
     adapter.save_checked(a.root/'committed.json',p)
     a.close();a=load();assert H(a.export())==prior;record(p);continue
    event=req['event'];i=req['index']
    s=n.Scope(approval,panel,ns,root,req['node'],prior,H(event),i)
    a.llm.complete=bridge=n.Bridge(s,lambda x:rpc('invoke',inv=x))
    out=n.observe(a,bridge,event,lambda scope,after,ops:None,adapter.save_checked)
    n.dbcheck(a);a.close();a=load();n.dbcheck(a)
    assert a.turn==i and H(a.export())==H(out)
    record(out)
  finally:a.close()

def hindsight():
 src=(O/'hs211.py').read_text()
 env={'__file__':__file__}
 exec(src[:src.index("env={'__name__'")],env)
 os.environ.update(PMBENCH_PG_BIN='/example/local/installation/18.1.0/bin',LANGSMITH_TRACING='false')
 P=env['P'];import native_runtime as mod
 mod.ROOT=D
 orig=mod.NativePort._dump
 def dump(self,n):
  self.db_env['PGPASSWORD']=self.pg.secret
  return orig(self,n)
 mod.NativePort._dump=dump
 helper=subprocess.Popen(['/example/workspace/personamem/envs/mem0_oss/bin/python','-u',str(P/'models_worker.py')],stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True)
 lock=threading.Lock()
 def local(kind,**kw):
  with lock:
   helper.stdin.write(json.dumps(dict(kind=kind,**kw))+'\n');helper.stdin.flush()
   return json.loads(timed47('MiniLM_'+kind,helper.stdout.readline))
 used={}
 def complete(op,req):
  assert op.startswith(f'hindsight/{ns}/turn_{a.step:04d}/native/') and op.endswith('/1') and op not in used
  used[op]=None
  val=rpc('invoke',inv=dict(phase=a.step,op=op,native=req))
  used[op]=mod.sha(val['content'])
  return val
 def ready():a.loop.run_until_complete(a._ready())
 def image(doc):
  snap=doc['native_snapshot'];path=D/snap['path']
  assert path.resolve().is_relative_to(a.root/'snapshots')
  return path,snap['sha256']
 a=None
 try:
  (D/'runtime').mkdir()
  a=mod.NativePort(ns,model,complete,root=D/'runtime/hindsight',embedding=lambda texts:local('embedding',texts=texts),rerank=lambda pairs:local('rerank',pairs=pairs),fixture=False)
  while True:
   req=next_action()
   if not req:break
   before=restored(req)
   if before is not None:
    path,sig=image(before)
    if not path.exists():shutil.copyfile(D/'in24.dump',path)
    assert hashlib.sha256(path.read_bytes()).hexdigest()==sig
    timed47('PG_restore',a.restore_state,before);ready()
   assert before is not None or a.ready_turn==0
   used.clear()
   if req['kind']=='read':
    assert req['index']==a.ready_turn
    x=a.retrieve_raw(a.ready_turn,req['query'])
    # Fresh private retrieval cache for the second native read.
    cache=a.root/'retrievals'
    if cache.exists():cache.rename(D/('first_'+req['q']))
    cache.mkdir(exist_ok=True)
    timed47('PG_restore',a.restore_state,before);ready()
    y=a.retrieve_raw(a.ready_turn,req['query']);assert x==y and not used and a.export_state()==before
    timed47('PG_restore',a.restore_state,before);ready()
    rpc('rank',rows=x,cold=y,image=H(before));continue
   if req['kind']=='write':
    assert a.ready_turn+1==req['index']
    ops=a.observe(req['event']);ready()
    assert a.ready_turn==req['index'] and ops and len(ops)==len(used) and all(used[t['operation']]==t['response_sha256'] for t in ops)
   state=a.export_state();path,sig=image(state)
   facts=a.loop.run_until_complete(a._fact_state())
   timed47('PG_reopen',a.restore_state,state);ready()
   assert a.export_state()==state and facts==a.loop.run_until_complete(a._fact_state())
   record(state,path.read_bytes())
 finally:
  if a:a.close()
  helper.stdin.close();helper.wait(timeout=45)
  for instance in env['instances']:instance.stop();instance.work.cleanup()
