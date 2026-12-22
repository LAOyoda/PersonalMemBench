"""Review excerpts. Deployment globals, run records and entry points omitted."""

import hashlib,json,zlib

from pathlib import Path

def H(x):return hashlib.sha256(x).hexdigest()

def digest(a):return H(json.dumps(a,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode())

def check(ok):
 if not ok:raise ValueError('invalid native checkpoint evidence')

def read_plan(b):
 B=Path(__file__).resolve().parent.parent
 a=(B/'prefix32_v195_20261218/BATCH3_APPROVED.json').read_bytes()
 check(H(a)=='HASH_02ba206a8b')
 group=json.loads(a)['groups'][b]
 p,m=b.split('__')
 check(m=='transmem' or (m in ('graphiti','hindsight') and p in ('kimi','gpt')))
 plan=json.loads(zlib.decompress((B/'v20_20261218'/(b+'.plan.z')).read_bytes()))
 check(plan['group']==b and plan['approval']==H(a) and plan['targets']==group['targets'] and len(plan['readers'])==589)
 return plan

def schema(d):
 d.execute('create table if not exists genesis217(b,ns,prior,anchor,primary key(b,ns))')
 d.execute('create table if not exists native_gate215(b,ns,node,parent,image,dependency,proof unique,primary key(b,ns,node))')
 d.execute('create table if not exists native_ops215(b,ns,node,ordinal,op unique,receipt unique,proof,primary key(b,ns,node,ordinal))')

def seal(d,plan,ns,node,prior,after,restored,requests,settlements,*,async_remaining,db_committed,index_committed,originals_known):
 check(d.in_transaction and async_remaining==0 and db_committed is True and index_committed is True and originals_known is True)
 b=plan['group'];parent,expected,idx,event=plan['events'][node]
 check(expected==ns and digest([parent,ns,idx,event])==node)
 check(after==restored and all(type(v)==str and len(v)==64 and len(bytes.fromhex(v))==32 for v in (prior,after)))
 check(len(requests)==len(settlements))
 r=d.execute('select image,proof from native_gate215 where b=? and ns=? and node=?',(b,ns,parent)).fetchone()
 if parent==ns:
  genesis=d.execute('select prior,anchor from genesis217 where b=? and ns=?',(b,ns)).fetchone()
  check(idx==0 and not r and genesis and tuple(genesis)==(prior,digest([b,ns,'empty',prior])))
 else:check(r and r[0]==prior and plan['events'][parent][2]==idx-1)
 rec=[]
 for i,((operation,req),s) in enumerate(zip(requests,settlements),1):
  check(s['state']=='SETTLED' and s['complete'] is True and s['http']==200 and s['op']==operation and s['request_sha']==req)
  check(s['group']==b and s['ns']==ns and s['node']==node and s['slot']==i and s['receipt_id'])
  check(type(s['amount_nano'])==int and s['amount_nano']>0 and s['input_tokens']>=0 and s['output_tokens']>0)
  rec.append((b,ns,node,i,operation,s['receipt_id'],digest(s)))
 key=digest([plan['approval'],b,ns,node,prior,after,r[1] if r else None,rec])
 # Publish the immutable edge and all operation bindings together, or neither.
 old=d.execute('select * from native_gate215 where b=? and ns=? and node=?',(b,ns,node)).fetchone()
 if old:
  check(tuple(old)==(b,ns,node,parent,after,prior,key))
  check([tuple(v) for v in d.execute('select * from native_ops215 where b=? and ns=? and node=? order by ordinal',(b,ns,node))]==rec)
  return key
 d.execute('savepoint native215')
 try:
  d.executemany('insert into native_ops215 values(?,?,?,?,?,?,?)',rec)
  d.execute('insert into native_gate215 values(?,?,?,?,?,?,?)',(b,ns,node,parent,after,prior,key))
 except BaseException:
  d.execute('rollback to native215');raise
 finally:d.execute('release native215')
 return key

def query_image(d,plan,qid):
 ns,node,fin,reader=plan['readers'][qid]
 check(fin==digest([node,'finalize-copy']) and reader==digest([node,'query-copy',qid]))
 row=d.execute('select image,proof from native_gate215 where b=? and ns=? and node=?',(plan['group'],ns,node)).fetchone()
 check(row)
 return (*row,fin,reader)
