"""Review excerpts. Deployment globals, run records and entry points omitted."""

from lanes23 import *

from native_receipts217 import prepare as graph_prepare

from barrier217 import seal,schema

from reader217 import ledger216,schema216

from tm26 import preview

def setup(d):
 schema(d);schema216(d)
 d.execute('''create table if not exists task23_native(b,ns,node,parent_image,tail,origin,proof,primary key(b,ns,node))''')
 d.execute('''create table if not exists call23_native(b,ns,node,ordinal,op unique,logical unique,binding,wire,previous,
  primary key(b,ns,node,ordinal))''')

def immutable(d,table,nkey,row):
 check(d.in_transaction and table in ('genesis217','call23_native','task23_native','native_reader216'))
 key=','.join('?'*len(row))
 cond=' and '.join(n+'=?'for n in dict(genesis217=['b','ns'],call23_native=['b','ns','node','ordinal'],
 task23_native=['b','ns','node'],native_reader216=['b','q'])[table])
 values=row[:nkey] if table!='native_reader216' else (row[0],row[3])
 r=d.execute('select * from '+table+' where '+cond,values).fetchone()
 if not r:d.execute('insert into '+table+' values('+key+')',row)
 else:check(tuple(r)==tuple(row))

def begin(d,r,ns,initial,restored):
 check(ns in r.root and initial==restored and len(bytes.fromhex(initial))==32)
 immutable(d,'genesis217',2,(r.b,ns,initial,digest([r.b,ns,'empty',initial])))

def ancestry(d,r,node,prior):
 parent,ns,i,h=r.plan['events'][node]
 check(node==digest([parent,ns,i,h]))
 if i==0:
  row=d.execute('select prior,anchor from genesis217 where b=? and ns=?',(r.b,ns)).fetchone()
  check(parent==ns and row and tuple(row)==(prior,digest([r.b,ns,'empty',prior])))
  return digest([ns,'root'])
 v=d.execute('''select t.tail,e.image,t.proof,e.proof from task23_native t join native_gate215 e using(b,ns,node)
 where t.b=? and t.ns=? and t.node=?''',(r.b,ns,parent)).fetchone()
 check(v and prior==v[1] and v[2]==v[3] and r.plan['events'][parent][1:3]==[ns,i-1])
 return v[0]

def build(f,c,r,node,prior,prev,slot,inv):
 parent,ns,idx,event=r.plan['events'][node];root=r.root[ns];b=r.b
 check(r.plan['approval']==f.P3==A and f.AUTH3['groups'][b]['targets']==r.plan['targets'] and ns==f.namespace3(b,root))
 if not r.tm:return graph_prepare(f,c,r.plan,root,node,prior,prev,slot,inv)
 p=b.split('__')[0];src=inv['source'];env=preview(b,src)
 wire=env['wire'];check(digest(wire)==env['wire_sha'] and env['source']==digest(src))
 role=(src.get('response_format')or{}).get('json_schema',{}).get('name','refresh')
 key=digest(['V21.1','personamem-v1-32k',b,src['model'],ns,node,prior,slot-1,role])
 check(inv['key']==key)
 tag=['transmem',node,slot,key]
 state=digest([b,ns,node,prior,prev,event,env['source'],slot,key])
 return dict(group=b,model=p,ns=ns,root=root,role='writer',op=f.key3(ns,tag),tag=tag,sha=env['wire_sha'],
             state=state,prev=prev,limit=src['max_tokens']),wire

def bind(d,f,c,r,node,prior,prev,slot,inv):
 check(d.in_transaction and type(slot)==int and slot>=1)
 x,w=build(f,c,r,node,prior,prev,slot,inv);ns=x['ns']
 head=ancestry(d,r,node,prior)
 if slot==1:check(prev==head)
 else:
  u=d.execute('''select op from call23_native where b=? and ns=? and node=? and ordinal=?''',(r.b,ns,node,slot-1)).fetchone()
  check(u and prev==u[0])
  rec=d.execute("select state,http,hold,reason from w2_op where j=?",(prev,)).fetchall()
  check(len(rec)==1 and tuple(rec[0])==('SETTLED',200,0,None))
 closed=d.execute('select 1 from task23_native where b=? and ns=? and node=?',(r.b,ns,node)).fetchone()
 if closed:check(d.execute('select 1 from call23_native where op=?',(x['op'],)).fetchone())
 immutable(d,'call23_native',4,(r.b,ns,node,slot,x['op'],x['tag'][-1],x['state'],x['sha'],prev))
 return x,w

def status(d,x):
 rows=d.execute('select state,http,hold,reason,req_sha from w2_op where j=?',(x['op'],)).fetchall()
 q=d.execute('select state from px32_queue where k=?',(x['op'],)).fetchone()
 if not rows:return 'NEW' if not q else 'BOUND'
 check(len(rows)==1 and rows[0][4]==x['sha'])
 if tuple(rows[0][:4])==('SETTLED',200,0,None) and q and q[0]=='DONE':return 'RECEIPT'
 return 'HOLD'

def commit(d,f,c,r,node,prior,invocations,applied,after,restored,*,pending,index_committed,db_committed,handback):
 check(d.in_transaction and type(pending)==int and pending==0 and after==restored and db_committed is True and index_committed is True)
 ns=r.plan['events'][node][1];head=prev=ancestry(d,r,node,prior)
 check(len(invocations)==len(applied)>0 and len(applied)==d.execute('select count(*) from call23_native where b=? and ns=? and node=?',(r.b,ns,node)).fetchone()[0])
 items=[];receipts=[];native=set()
 for i,inv in enumerate(invocations,1):
  x,wire=bind(d,f,c,r,node,prior,prev,i,inv)
  check(status(d,x)=='RECEIPT')
  op=x['tag'][-1];source=inv.get('native_sha') or inv.get('op') or inv.get('key')
  check(source and source not in native);native.add(source)
  evidence=handback(f,d,x,wire,f.Third.phase,op)
  check(applied[i-1]==digest([op,x['sha'],evidence['text']]))
  items.append((op,x['sha']));prev=x['op']
  receipts.append(dict(evidence,group=r.b,ns=ns,node=node,slot=i))
 d.execute('savepoint edge23')
 try:
  proof=seal(d,r.plan,ns,node,prior,after,restored,items,receipts,async_remaining=pending,
             db_committed=db_committed,index_committed=index_committed,originals_known=True)
  immutable(d,'task23_native',3,(r.b,ns,node,prior,prev,head,proof))
 except BaseException:
  d.execute('rollback to edge23');raise
 finally:d.execute('release edge23')
 return proof,prev

def reader(d,f,c,g,r,q,visible,source,cold,retrieved,reopened):
 b=r.b;p,m=b.split('__');ns,node,fin,query=r.plan['readers'][q]
 check(d.in_transaction and visible==c.meta[q]['visible_history_sha256'] and f.namespace3(b,r.root[ns])==ns)
 image,edge,final,branch=r.reader(d,q,ns,visible)
 check((image,final,branch)==(source,fin,query) and cold==image and type(retrieved)==list and retrieved==reopened and all(type(a)==str for a in retrieved))
 v=d.execute('select proof,tail from task23_native where b=? and ns=? and node=?',(b,ns,node)).fetchone()
 check(v and v[0]==edge)
 wire,stats=c.reader((p,m,q),retrieved,visible)
 check(max(stats['memory_section_tokens'],stats['memory_section_tokens_in_message'])<=1024)
 check(wire['max_output_tokens']==256 and wire['store'] is False and wire['stream'] is False)
 actual=f.w.v12.ds.wire_for(wire['input'],'reader') if p=='deepseek' else wire
 tag=['reader',q];k=f.key3(ns,tag)
 x=dict(group=b,model=p,ns=ns,root=r.root[ns],role='reader',op=k,tag=tag,sha=digest(actual),state=image,prev=v[1],limit=256,q=q)
 a,l,t=f.native214(g,x,f.canonical(actual).encode())
 check(a>=l>0 and t>=256)
 proof=digest([A,b,ns,q,node,edge,fin,query,visible,image,digest(retrieved),stats['memory_sha'],x['sha']])
 immutable(d,'native_reader216',2,(b,ns,node,q,query,proof,x['sha']))
 return x,wire,proof
