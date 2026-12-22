"""Review excerpts. Deployment globals, run records and entry points omitted."""

from pathlib import Path

import os,sys,tempfile,hashlib,zipfile,types,collections,dataclasses,json

import numpy as np

def deny(k,args):
 if k.startswith(('socket.connect','socket.send','socket.getaddrinfo','subprocess.Popen')):raise PermissionError('isolated')

import graphmem_module as gm,updater,config_0 as cfg

from collections import deque

import graph_store

def encode(x):
 if dataclasses.is_dataclass(x):
  assert type(x).__name__ in allowed
  return ['d',type(x).__name__,{i:encode(j) for i,j in vars(x).items()}]
 if isinstance(x,deque):return ['q',x.maxlen,list(map(encode,x))]
 if isinstance(x,np.ndarray):return ['n',str(x.dtype),x.tolist()]
 if isinstance(x,dict):return ['m',[[encode(i),encode(j)]for i,j in x.items()]]
 if type(x)in (list,tuple,set):return [type(x).__name__,list(map(encode,sorted(x)if type(x)is set else x))]
 assert type(x)in (float,int,str,bool,type(None)),type(x)
 return x

def decode(x):
 if type(x)!=list:return x
 if x[0]=='d':return allowed[x[1]](**{k:decode(v)for k,v in x[2].items()})
 if x[0]=='q':return deque(map(decode,x[2]),maxlen=x[1])
 if x[0]=='m':return {decode(k):decode(v)for k,v in x[1]}
 if x[0]=='n':return np.asarray(x[2],dtype=np.dtype(x[1]))
 return {'set':set,'list':list,'tuple':tuple}[x[0]](map(decode,x[1]))

def data(x):return json.dumps(x,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()

def updater_state(g):
 return encode({k:v for k,v in vars(g._updater).items() if k not in ('_graph','_llm','_embed_model','_cfg','_llm_logger','_context_cache')})

def valid(path):
 return {f.relative_to(path).as_posix():H(f.read_bytes())for f in sorted(path.rglob('*')) if f.is_file() and f.name!='index.json'}

def seal(g,path,identity,pending):
 stage=path.with_name(path.name+'.pending');assert not path.exists()
 stage.mkdir()
 g.save_snapshot(str(stage))
 (stage/'updater.json').write_bytes(data([updater_state(g),encode(pending)]))
 stamp=data([code,identity,valid(stage)])
 (stage/'index.json').write_bytes(stamp)
 os.rename(stage,path)
 return H(stamp)

def resume(path,identity,digest,factory):
 stamp=(path/'index.json').read_bytes()
 if H(stamp)!=digest or json.loads(stamp)!=[code,identity,valid(path)]:raise ValueError('untrusted or incomplete')
 g=factory();g.load_snapshot(str(path))
 state,pending=json.loads((path/'updater.json').read_bytes())
 fields=decode(state)
 assert set(fields)==set(decode(updater_state(g)))
 vars(g._updater).update(fields)
 return g,decode(pending)

class Emb:
 def encode(self,text,**k):return np.array([.6,.8],np.float32)

def make():return gm.GraphMemModule(None,config=cfg,embed_model=Emb(),nlp=lambda _:types.SimpleNamespace(noun_chunks=[]))

def test():
 with tempfile.TemporaryDirectory(dir=B)as tmp:
  p=Path(tmp)/'test';g=make()
  g.process_turn_core('sample', 'history', 1,1,1)
  pending=g.prepare_post_turn_call(1);assert pending
  key=['mock','A','head',1]
  stamp=seal(g,p,key,pending)
  native=make();native.load_snapshot(str(p))
  print('missing updater in unmodified load',updater_state(g)!=updater_state(native))
  a,r=resume(p,key,stamp,make)
  assert data(encode(r))==data(encode(pending)) and updater_state(a)==updater_state(g)
  assert data(encode(vars(a._graph)))==data(encode(vars(g._graph)))
  a.apply_pending_call(r,{'states':[]});a.advance_turn()
  g.apply_pending_call(pending,{'states':[]});g.advance_turn()
  assert updater_state(a)==updater_state(g)
  b,r2=resume(p,key,stamp,make);assert b._global_turn+1==a._global_turn
  for case in (0,1):
   if case:(p/'updater.json').write_text('[]')
   try:resume(p,key if case else ['mock','B','head',1],stamp,make)
   except ValueError:continue
   raise AssertionError('bad restore')
  print('PASS graph state, pending call, next transition, independent branch, namespace and corruption refusal')
