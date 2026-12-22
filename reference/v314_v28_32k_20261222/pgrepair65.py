"""Review excerpts. Deployment globals, run records and entry points omitted."""

from pathlib import Path

import json,hashlib,zlib

def lookup(b,ns,q):
 a=bytarget.get((b,q))
 return a if a and a['n']==ns else None

def valid(f,d,b,ns,q,path):
 a=lookup(b,ns,q)
 if not a or a['node'] not in path:return False
 if d.execute("select 1 from w2_job where b=? and q=?",(b,q)).fetchone():return False
 if d.execute("select 1 from px215_slot where slot=?",(f.digest([f.P3,b,ns,['reader',q]]),)).fetchone():return False
 rec=d.execute("""select x.meta,o.id,o.response_sha,o.req_sha from px32_queue v join px3_bind x using(k)
 join w2_op o on o.j=x.k join px_choice h on h.oid=o.id and h.k=v.k
 join px_receipt r on r.k=h.k and r.oid=h.oid and r.sha=o.response_sha and r.pos=h.pos and r.processed='SETTLED'
 where v.k=? and v.b=? and v.role='writer' and v.state='DONE' and o.state='SETTLED' and o.http=200 and o.hold=0 and o.seq=1 and o.estimated is not null""",(a['j'],b)).fetchall()
 if len(rec)!=1 or tuple(rec[0][1:])!=(a['oid'],a['resp'],a['req']):return False
 x=json.loads(rec[0][0])
 return x['tag']==['pgmem',a['node'],a['phase'],a['idx'],a['op']] and x['ns']==ns and x['root']==a['root'] and f.pg_identity216(d,x)

def confirm(f,b,ns,q,prev,tag,state,wire,iso=None):
 a=lookup(b,ns,q)
 if not a or prev!=a['j']:return
 e=a['proof']
 if e.get('iso'):
  f.require3(e['iso']==iso and e['tag'][:-1]==tag[:-1] and e['request']==f.digest(wire) and e['parent']==prev,'PG28_NATIVE_UUID_DRIFT')
  return
 if tag[0]=='reader' and e['role']=='reader' and q!=e['qid']:
  f.require3(state==e['state'],'PG28_READER_CUTOFF')
  return
 f.require3(e['parent']==prev and e['tag']==tag and e['request']==f.digest(wire) and e['next']==f.key3(ns,tag) and e['state']==state,'PG28_FOLLOWUP')

def commit(f,b,ns,q,k,ev):
 a=lookup(b,ns,q)
 if a and k==a['j']:
  f.require3(a['proof']['prior']==[k,f.digest(ev),ev['after']['graph_sha']] and ev['receipt']==a['resp'] and ev['binding']==a['req'],'PG28_CHANGED')
