"""Review excerpts. Deployment globals, run records and entry points omitted."""

from barrier217 import check,query_image,digest

def schema216(d):
 d.execute("""create table if not exists native_reader216(
 b,ns,node,q,query unique,proof,request,primary key(b,q))""")
 d.execute("""create table if not exists native_result216(
 b,q,proof,oid unique,rid unique,evidence,primary key(b,q))""")

def prepare216(d,f,c,g,plan,q,visible,answer_at,loaded,cold,retrieved,reopened):
 check(d.in_transaction and visible==answer_at and visible==c.meta[q]['visible_history_sha256'])
 b=plan['group'];p,m=b.split('__');ns,node,fin,query=plan['readers'][q]
 check(p in ('kimi','gpt') and m in ('graphiti','hindsight') and b in f.NATIVE214 and plan['approval']==f.P3)
 image,edge,final,reader=query_image(d,plan,q)
 check(image==loaded==cold and (fin,query)==(final,reader))
 check(type(retrieved)==list and retrieved==reopened and all(type(v)==str for v in retrieved))
 wire,stats=c.reader((p,m,q),retrieved,visible)
 check(max(stats['memory_section_tokens'],stats['memory_section_tokens_in_message'])<=1024)
 check(wire['max_output_tokens']==256 and wire['model']==f.MODELS[p] and wire['store'] is False and wire['stream'] is False)
 reserve,liquid,tokens=f.native214(g,dict(group=b,model=p,role='reader',limit=256),f.canonical(wire).encode())
 check(reserve>=liquid>0 and tokens>=256)
 proof=digest([f.P3,b,ns,q,node,edge,final,reader,visible,image,digest(retrieved),stats['memory_sha'],digest(wire)])
 r=(b,ns,node,q,query,proof,digest(wire))
 old=d.execute('select * from native_reader216 where b=? and q=?',(b,q)).fetchone()
 if old:check(tuple(old)==r)
 else:d.execute('insert into native_reader216 values(?,?,?,?,?,?,?)',r)
 return wire,proof

def ledger216(d,b,q,proof,oid,rid,answer,used):
 check(d.in_transaction and type(used)==int and 0<used<=256 and oid and rid and answer)
 row=d.execute("select proof,request from native_reader216 where b=? and q=?",(b,q)).fetchone()
 check(row and row[0]==proof)
 # Require the unique paid operation and original accepted response, then bind its Reader receipt.
 r=d.execute("""select o.state,o.http,o.provider,o.req_sha,o.response_sha,o.hold,o.estimated,v.state
 from w2_op o join w2_job j on j.id=o.j join w2_answer a on a.oid=o.id and a.j=j.id and a.proof=o.cp_sha and a.answer=j.cp
 join px32_usage u on u.oid=o.id and u.amount=o.estimated and u.reason is null and json_extract(u.usage,'$.output_tokens')=?
 join px32_queue v on v.k=j.id where o.id=? and o.b=? and j.b=o.b and j.q=? and j.state='COMPLETED'
 and o.role='reader' and v.role=o.role and o.reason is null and o.seq=1
 and (select count(*) from w2_op u where u.j=j.id)=1""",(used,oid,b,q)).fetchall()
 check(len(r)==1)
 state,http,provider,req,resp,hold,cost,st=r[0]
 check((state,http,provider,req,hold,st)==('SETTLED',200,rid,row[1],0,'DONE') and resp and cost>0)
 check(d.execute('select 1 from px32 where id=(select j from w2_op where id=?) and receipt=? and body=?',(oid,resp,answer)).fetchone())
 d.execute('insert into native_result216 values(?,?,?,?,?,?)',(b,q,proof,oid,rid,digest([proof,oid,rid,req,resp,cost,answer,used])))
