"""Review excerpts. Deployment globals, run records and entry points omitted."""

import logic59 as lx,front62 as fr,compat62 as compat58

import supply57

import ramp56 as rr56

import core54 as fix53

import lane57 as lane

import compile48

import live37 as r37

import recovery36 as rec36

import os,time,hashlib,json,threading,shutil,traceback,zlib,tempfile

from pathlib import Path

import journal26 as j

import guard47

from callback47 import Pending

import finish40,fast40,junction42

import policy26 as policy25

import compat26

import limited26

import ds40 as ds27, official54 as official28

from channel47 import child,H,B

import tm26 as tm25r

from tm26 import preview

def caps(m):return {'transmem':(1024,8192),'graphiti':(16384,),'hindsight':(2048,)}[m]

def valid(x,v):
 m=x['group'].split('__')[1];p=x['model'];n=x['limit']
 assert n in caps(m) and x['tag'][0]==m and x['group']==p+'__'+m
 if m=='transmem':
  extra={'chat_template_kwargs':v['chat_template_kwargs']}
  body=dict(model=v['model'],messages=v['messages' if p=='deepseek' else 'input'],max_tokens=n,temperature=v['temperature'],extra_body=extra)
  if n==8192:
   extra['top_k']=20 if p=='gpt' else v['top_k'];body['top_p']=v['top_p']
   body['response_format']=v['response_format'] if p=='deepseek' else dict(type='json_schema',json_schema={a:t for a,t in v['text']['format'].items() if a!='type'})
  return preview(x['group'],body)['wire']==v
 return v['text']['format']==dict(type='json_object') and v['max_output_tokens']==n and v['store'] is False

def tmquote(g,x,raw,w,price):
 v=json.loads(raw);p=x['model'];cap=x['limit']
 assert v['stream'] is False and valid(x,v) and raw==w.canonical(v).encode() and x['sha']==hashlib.sha256(raw).hexdigest()
 i=len(raw)+(6000 if p=='gpt'else 256)
 assert i+cap<=g.c.context_limits[p]
 if p=='gpt':
  limit=max(4096,cap)
  assert i+limit<=272000
  a,l,t=w.quote(g,'gh','writer',w.canonical(dict(v,max_output_tokens=4096)).encode())
  cost=max(g.reserve(p,v),price.amount(p,i,limit,uncertain_cache=True))
 else:
  a,l,t=w.quote(g,'fk' if p=='kimi' else 'fd','writer',raw)
  cost=w.core.kimi_dedicated_cost(dict(input_tokens=i,output_tokens=cap)) if p=='kimi' else w.v12.ds.quote_scenario(i,cap)
 assert 0<l<=a and cost>0 and t>0
 return max(a,cost),max(l,cost),max(t,i+cap)

def setup(d):
 d.execute('create table if not exists stop_v28(b,ns,node,at,reason,primary key(b,ns))')
 d.execute('create table if not exists stop_v27(b,ns,node,at,reason,primary key(b,ns))')
 d.execute('create table if not exists id_v26(op text primary key,logical text unique not null,wire text not null)')
 d.execute('create table if not exists stop_v26(b,ns,node,at,reason,primary key(b,ns))')
 official28.setup(d);rec36.setup(d)
 j.setup(d);r37.setup(d);guard47.setup(d)
 d.execute('create table if not exists tm25_protocol(k primary key,ns,version,original,wire,removed)')
 d.execute('create table if not exists format25(b,ns,node,response,wire,raw,normalized,rule,primary key(b,ns,node,response))')
 d.execute('create table if not exists image24(b,ns,node,sha,packed,blob,proof,primary key(b,ns,node))')
 d.execute('create table if not exists failure24(b,ns,node,q,stage,reason,at,primary key(b,ns,node,q))')

def claim(d,x,registration=False):
 fr.check(d,x)
 assert tm25r.valid(d,x)
 assert fr.ds_permit(d,x)
 if registration:fr.should_wait(d,x)
 b,ns,k=x['group'],x['ns'],x['op']
 if x['role']=='writer':
  t=x['tag']
  row=d.execute('select logical,binding,wire,previous from call23_native where b=? and ns=? and node=? and ordinal=? and op=?',(b,ns,t[1],t[2],k)).fetchone()
  assert row and tuple(row)==(t[3],x['state'],x['sha'],x['prev'])
 else:
  assert d.execute('select 1 from native_reader216 where b=? and ns=? and q=? and request=?',(b,ns,x['q'],x['sha'])).fetchone()
 assert not d.execute("select 1 from w2_op o left join px32 v on v.id=o.j where o.b=? and o.req_sha=? and (o.reason='V25_PROVIDER_NOTICE' or lower(v.body) like 'this request cannot be processed because it contains content that the ai provider cannot accept%')",(b,x['sha'])).fetchone()
 assert fast40.permitted(d,x,registration) or fr.distinct_held(d,x)
 if registration:fr.register(d,x)

def admits(d,x):
 if x['group'] in (r37.G,r37.K,ds27.DS) and x['op'] not in r37.attached:return False
 try:claim(d,x)
 except AssertionError:return False
 return space()

def space():
 return shutil.disk_usage(B).free>12.5*2**30 and shutil.disk_usage('/tmp').free>900*2**20

def park(base,data):
 fp=hashlib.sha256(data).hexdigest();base.mkdir(exist_ok=True,mode=0o700)
 path=base/fp
 if not path.exists():
  with tempfile.NamedTemporaryFile(dir=base,delete=False)as t:
   t.write(data);t.flush();os.fsync(t.fileno())
  os.replace(t.name,path)
 assert not path.is_symlink() and hashlib.sha256(path.read_bytes()).hexdigest()==fp
 return fp

def edge47(op,inv):
 v=op.invoke(inv)
 return dict(key=inv['key'],request=j.digest(inv['source']),state=v['state'],http=v['http'],receipt=v['receipt_id'],finish='stop',model=inv['source']['model'],text=v['text'],input=v['input_tokens'],output=v['output_tokens'],estimated_nano=v['amount_nano'])

class Lane:
 def __init__(self,f,t,e,b,root,r,folder,exchange):
  self.f=f;self.t=t;self.e=e;self.b=b;self.root=root;self.r=r;self.ns=f.namespace3(b,root)
  self.folder=folder;self.act=exchange;self.m=b.split('__')[1];self.base=t.dir/'native24'
  self.node=self.ns;self.phase='init';self.q=''
 def check(self):
  assert not self.e.stop() and not self.e.halt.is_set() and space()
 def enqueue(self,x,wire):
  self.check()
  f=self.f;e=self.e
  assert x['group']==self.b and x['ns']==self.ns and x['root']==self.root
  if x['role']=='writer':assert valid(x,wire)
  if x['ns']==trial32 and x['tag'][1]==node32 and x['role']=='writer' and x['tag'][2]==3:
   assert [x['op'],x['sha'],x['prev'],x['state']]==follow32
  try:
   active.binding=x
   k=fr.after_race(self,x,lambda:self.t.enqueue(e,self.b,self.root,x['tag'],x['prev'],x['state'],wire,x.get('q')))
  finally:active.binding=None
  assert k==x['op'] and self.t.nodes[k]==x
  r37.attached.add(k)
  try:self.t.wait(e,k)
  finally:r37.attached.discard(k)
  return k
 def image(self,node):
  with self.f.read211(self.e)as d:
   row=d.execute('select * from image24 where b=? and ns=? and node=?',(self.b,self.ns,node)).fetchone()
   if not row:return
   assert H(list(row[:-1]))==row[-1]
   if node!=self.ns:
    assert d.execute('select 1 from native_gate215 where b=? and ns=? and node=? and image=?',(self.b,self.ns,node,row[3])).fetchone()
  frozen=(self.b,self.ns,node,tuple(row))
  packed=self.f.file3(self.base/row[4],row[4])
  if getattr(self,'_key47',None)==frozen:data=self._cache47
  else:data=zlib.decompress(packed);self._cache47=data;self._key47=frozen
  assert H(json.loads(data))==row[3]
  (self.folder/'in24').write_bytes(data)
  if row[5]:(self.folder/'in24.dump').write_bytes(self.f.file3(self.base/row[5],row[5]))
  return row[3]
 def seal(self,frame,op):
  self.check()
  blob=frame['blob'];a=frame['image'];c=frame['cold']
  data=(self.folder/'out24').read_bytes();state=json.loads(data)
  assert H(state)==a==c and state['namespace']==self.ns
  assert bool(blob)==(self.m=='hindsight')
  if blob:assert park(self.base,(self.folder/'dump24').read_bytes())==blob==state['native_snapshot']['sha256']
  packed=park(self.base,zlib.compress(data,3))
  hdr=[self.b,self.ns,self.node,a,packed,blob]
  with self.e.g.tx()as d:
   if op:
    assert not op.stopped
    j.commit(d,self.f,self.t.c,self.r,self.node,op.prior,op.inv,op.applied,a,c,pending=0,index_committed=True,db_committed=True,handback=self.f.handback)
   else:j.begin(d,self.r,self.ns,a,c)
   d.execute('insert into image24 values(?,?,?,?,?,?,?)',(*hdr,H(hdr)))
  assert self.image(self.node)==a
  return a
 def run(self,qs):
  active.tok58=self.t.c.tok
  f=self.f;t=self.t;r=self.r;ns=self.ns;e=self.e
  self.check()
  if not self.image(ns):self.seal(self.act(dict(kind='init',index=0)),None)
  for q in qs:
   self.check()
   self.q=q;self.phase='route'
   zone,target,_,_=r.plan['readers'][q];assert zone==ns
   path=[];v=target
   while v!=ns:
    path.append(v);v=r.plan['events'][v][0]
   for node in reversed(path):
    self.node=node
    with f.read211(e)as d:
     if d.execute('select 1 from image24 where b=? and ns=? and node=?',(self.b,ns,node)).fetchone():continue
     if d.execute("select 1 from failure24 where b=? and ns=? and node=? and stage='write'",(self.b,ns,node)).fetchone() and not rec36.eligible(d,self.b,ns,node) and not r37.recovered(d,self.b,ns,node) and not enabled25(d,self.b,ns,node) and not local30(d,self.b,ns,node) and not (self.b==r37.G and guard47.gvalid(d,ns) and guard47.data['g'][ns][1]==node):raise ValueError('blocked ancestor')
    self.phase='write';self.check()
    parent,owner,idx,_=r.plan['events'][node];assert owner==ns
    prior=self.image(parent);assert prior
    op=Pending(f,t.c,r,node,prior,e.g.tx,self.enqueue,f.handback,lambda:f.read211(e))
    event=r.delta(ns,node,parent)
    if self.m=='hindsight':event=j.hs_observation(ns,idx+1,event)
    def invoke(inv):
     if getattr(e,'native_mock24',None):e.native_mock24(self.b,inv)
     if self.m=='graphiti':
      raw=op.graphiti(inv)
      if REPAIR25:
       parsed=policy25.unwrap(inv['stage'],raw['body'])
       rule='V25-EdgeDuplicate-empty-v1'
       if self.b=='gpt__graphiti' and inv['stage']=='EdgeDuplicate' and raw['request_sha']==compat26.REQ:
        with f.read211(e) as d:
         w,=d.execute('select wire from w2_op where j=? and req_sha=? and response_sha=? and state=? and http=200 and seq=1 and hold=0',(op.tail,compat26.REQ,compat26.RESP,'SETTLED')).fetchone()
        parsed=compat26.recover_graph(raw['body'],json.loads(zlib.decompress(w)),raw['request_sha'],raw['response_sha'])
        rule='V26-EdgeDuplicate-pinned-values'
       if self.b==fix53.GG and inv['stage']=='EdgeDuplicate' and parsed==raw['body'] and 'properties' in parsed:
        with f.read211(e) as d:
         parsed=compat58.extract(d,op.tail,raw)
         oldrule=d.execute('select rule from format25 where b=? and ns=? and node=? and response=?',(self.b,self.ns,node,raw['response_sha'])).fetchone()
        rule=(oldrule[0] if oldrule else 'V28-EdgeDuplicate-proven-values') if parsed!=raw['body'] else 'V24.6-EdgeDuplicate-verified-values' if self.ns in fr.held[fr.GG] or self.ns in fr.s['roots'][fr.GG] else 'V24.2-EdgeDuplicate-exact-empty-values'
       if self.b==fr.KG and inv['stage']=='EdgeDuplicate' and parsed==raw['body']:
        import compat26 as duplicate_check
        try:decoded=json.loads(parsed,object_pairs_hook=duplicate_check.unique)
        except ValueError:decoded=None
        if decoded=={'title':'EdgeDuplicate','type':'object','properties':{'duplicate_facts':[],'contradicted_facts':[]}}:
         parsed=json.dumps(decoded['properties'],separators=(',',':'))
         rule='V27-returned-explicit-empty-arrays'
        elif isinstance(decoded,dict) and 'properties' in decoded:
         with f.read211(e)as d:
          parsed=compat58.extract_kimi(d,op.tail,raw)
         rule='V28-Graphiti-verified-explicit-index-arrays'
       if parsed!=raw['body']:
        info=[raw['request_sha'],policy25.H(raw['body']),policy25.H(parsed)]
        if info[0]==REPAIR25[0]:assert info==REPAIR25 and raw['response_sha']==RESP25
        with e.g.tx()as d:
         entry=(self.b,self.ns,node,raw['response_sha'],*info,rule)
         entry=fr.old_format(d.execute('select * from format25 where b=? and ns=? and node=? and response=?',entry[:4]).fetchone(),entry)
         d.execute('insert or ignore into format25 values(?,?,?,?,?,?,?,?)',entry)
         assert tuple(d.execute('select * from format25 where b=? and ns=? and node=? and response=?',entry[:4]).fetchone())==entry
        return dict(raw,body=parsed,body_sha=H(parsed))
      return raw
     if self.m=='hindsight':return op.hindsight(inv['op'],inv['native'])
     import asyncio
     rpcresult=asyncio.run(op.transmem(inv['key'],inv['source'])) if 'edge' not in inv else edge47(op,inv)
     if self.b==tm25r.GROUP and inv['source'].get('response_format',{}).get('json_schema',{}).get('name')=='EdgeDuplicate':
      transport=tm25r.preview(self.b,inv['source'])['wire']
      assert transport['text']['format']==tm25r.PACK30
      text=tm25r.unpack30(rpcresult['text'])
      with e.g.tx() as db:
       row=verified30(db,op.tail,rpcresult['receipt'],transport)
       assert row and row[1]==H(transport)
       entry=(self.b,ns,node,row[0],row[1],H(rpcresult['text']),H(text),'V30.EdgeDuplicate.presence_union')
       db.execute('insert or ignore into format25 values(?,?,?,?,?,?,?,?)',entry)
       assert tuple(db.execute('select * from format25 where b=? and ns=? and node=? and response=?',entry[:4]).fetchone())==entry
      rpcresult=dict(rpcresult,text=text)
     if self.b==fr.K:
      cap=inv['source'].get('max_tokens',inv['source'].get('max_output_tokens'))
      if rpcresult['output']>cap:
       visible=t.c.tok.count(rpcresult['text'])
       assert 0<visible<=cap
       print('V246_NATIVE_VISIBLE',self.ns[:10],op.tail[:12],rpcresult['output'],visible,cap,flush=True)
       rpcresult['output']=visible
     return rpcresult
    out=self.act(dict(kind='write',event=event,index=idx+1,prior=prior,node=node),invoke)
    self.seal(out,op)
   self.node=target;self.phase='read';img=self.image(target);assert img
   obj=t.c.questions[q];query=obj.question+'\n\n'+obj.options_raw
   if r.tm:query=obj.question
   req=dict(kind='read',index=len(path),prior=img,q=q,query=query)
   rank=self.act(req)
   assert rank['image']==img and rank['rows']==rank['cold']
   chunks=rank['rows']
   if r.tm:
    assert len(chunks)==1
    lines=[]
    for ln in chunks[0]:
     if t.c.tok.count('\n'.join(lines+[ln]))<=8192:lines.append(ln)
    chunks=['\n'.join(lines)]if lines else []
   with e.g.tx()as d:
    x,wire,proof=j.reader(d,f,t.c,e.g,r,q,r.cuts[q][0],img,img,chunks,list(chunks))
   with f.read211(e)as d:
    assert not d.execute('select 1 from native_result216 where b=? and q=?',(self.b,q)).fetchone()
   k=self.enqueue(x,wire)
   with e.g.tx()as d:
    oid,rid,val=d.execute('select o.id,o.provider,a.answer from w2_op o join w2_answer a on o.id=a.oid where o.j=?',(k,)).fetchone()
    used=d.execute("select json_extract(usage,'$.output_tokens') from px32_usage where oid=?",(oid,)).fetchone()[0]
    finish40.seal(d,f,t,self.b,q,proof,oid,rid,val,used)
   print('NATIVE24_COMMIT',self.b,q,flush=True)

def routes(f,t,b):
 def history(ctx,q,n):
  obj=t.c.questions[q]
  assert obj.shared_context_id==ctx and obj.end_index==n
  return list(t.c.contexts[ctx][:n])
 return j.Routes(b,f.AUTH3,f.GRAPH3,history,B)

def unit(f,t,e,b,r,root,qs):
 ns=f.namespace3(b,root)
 with child(dict(b=b,ns=ns,approval=f.P3,root=root))as (folder,exchange):
  lane=Lane(f,t,e,b,root,r,folder,exchange)
  try:lane.run(qs)
  except Exception as err:
   if not getattr(e,'mock_driver',None) and not e.halt.is_set() and not e.stop():
    trace=[(Path(xx.filename).name,xx.lineno)for xx in traceback.extract_tb(err.__traceback__)[-7:]]
    info=f.canonical([type(err).__name__,trace])
    with e.g.tx()as d:
     r37.failure(d,b,ns,lane.node,lane.q,lane.phase,info,time.time())
     if b in fr.GROUPS:
      d.execute('insert or ignore into stop_v28 values(?,?,?,?,?)',(b,ns,lane.node,time.time(),info))
      d.execute('insert or ignore into stop_v27 values(?,?,?,?,?)',(b,ns,lane.node,time.time(),info))
      d.execute('insert or ignore into stop_v26 values(?,?,?,?,?)',(b,ns,lane.node,time.time(),info))
     if ns in fr.cold:
      d.execute('create table if not exists v246_cold_stop(ns text primary key,at real,reason text)')
      d.execute('insert or ignore into v246_cold_stop values(?,?,?)',(ns,time.time(),info))
    print('NATIVE24_HOLD',b,lane.phase,info,flush=True)
   raise


def replayable26(d,b,ns,node):
 if b!='gpt__graphiti':return False
 cap=json.loads(Path(__file__).with_name('replay26.json').read_bytes())
 if (ns,node)!=(cap['ns'],cap['node']):return False
 if d.execute('select 1 from image24 where b=? and ns=? and node=?',(b,ns,node)).fetchone():return False
 rows=d.execute('''select c.ordinal,o.req_sha,o.response_sha,o.state,o.http,o.seq,o.hold from call23_native c left join w2_op o on c.op=o.j where c.b=? and c.ns=? and c.node=? order by c.ordinal''',(b,ns,node)).fetchall()
 return len(rows)==3 and all((i,*tuple(row[3:]))==(row[0],'SETTLED',200,1,0) for i,row in enumerate(rows,1)) and tuple(rows[-1][1:3])==(compat26.REQ,compat26.RESP)

def enabled25(d,b,ns,node):
 if b==tm25r.GROUP and proof32(d,b,ns,node):return True
 if fr.ok(d,b,ns,node):return True
 if fix53.match(d,b,ns,node):return True
 if replayable26(d,b,ns,node):return True
 if b!='gpt__graphiti' or not REPAIR25:return False
 row=d.execute("""select o.req_sha,o.response_sha,o.state,o.http,o.seq,o.hold,z.body from call23_native c
  join w2_op o on c.op=o.j join px32 z on z.id=o.j where c.b=? and c.ns=? and c.node=? and c.ordinal=5""",(b,ns,node)).fetchall()
 return (len(row)==1 and tuple(row[0][:6])==(REPAIR25[0],RESP25,'SETTLED',200,1,0) and policy25.H(row[0][6])==REPAIR25[1]
   and d.execute("select count(*) from call23_native where b=? and ns=? and node=?",(b,ns,node)).fetchone()[0]==5)

def eligible25(d,b):
 if b!='gpt__graphiti' or not REPAIR25:return None
 for ns,node in d.execute("select ns,node from failure24 where b=? and stage='write' group by ns,node",(b,)):
  if not replayable26(d,b,ns,node):continue
  if d.execute("select 1 from failure24 f where b=? and ns=? and (node!=? or stage!=?) and not exists(select 1 from image24 i where i.b=f.b and i.ns=f.ns and i.node=f.node and f.stage='write')",(b,ns,node,'write')).fetchone():continue
  if policy25.permitted(d,b,ns):return ns
 return None

def proof32(d,b,ns,node):
 if b!=tm25r.GROUP or ns!=trial32 or node!=node32:return False
 if [tuple(t)for t in d.execute('select * from failure24 where b=? and ns=?',(b,ns))]!=[local32]:return False
 if not policy25.permitted(d,b,ns):return False
 live=d.execute('''select c.ordinal,c.op,c.wire,o.response_sha,o.cp_sha from call23_native c join w2_op o on o.j=c.op
 join px_choice x on x.k=o.j and x.oid=o.id join px_receipt r on r.oid=o.id and r.k=o.j and r.sha=o.response_sha and r.processed='SETTLED'
 where c.ns=? and c.node=? and c.b=? and c.ordinal<=2 and o.http=200 and o.state='SETTLED' and o.hold=0 and o.seq=1 and o.estimated is not null order by 1''',(ns,node,b))
 return [tuple(z)for z in live]==receipts32

def tm30slots(d,blocked):
 b=tm25r.GROUP
 if not tm25r.excluded<=blocked or not tm25r.pinned(d):return 0,None
 # No retries of past rejected requests. A single unaffected root first.
 ok=d.execute('''select 1 from image24 i join native_gate215 g using(b,ns,node) join task23_native m using(b,ns,node)
 join call23_native c using(b,ns,node) join w2_op o on o.j=c.op
 where i.b=? and i.ns=? and i.node!=i.ns and i.sha=g.image and g.proof=m.proof and o.rowid>162200
 and o.state='SETTLED' and o.hold=0 and o.http=200
 and not exists(select 1 from call23_native x left join w2_op y on y.j=x.op where x.node=c.node and x.ns=c.ns and x.b=c.b and (y.j is null or y.state!='SETTLED' or y.seq!=1 or y.hold!=0))''',(b,G30)).fetchone()
 if not ok:return (0,None) if G30 in blocked else (1,G30)
 now=time.time()
 bad,good,throttle=d.execute('''select coalesce(sum(case when state in ('QUARANTINED','UNKNOWN') then 1 else 0 end),0),
 count(distinct case when state='SETTLED' and http=200 and hold=0 then c.ns end),
 coalesce(sum(case when http=429 then 1 else 0 end),0) from w2_op o join call23_native c on o.j=c.op and c.b=o.b where o.b=? and o.settled>?''',(b,now-300)).fetchone()
 if bad>=3 or throttle>=2:return 0,None
 if bad or throttle:return 1,None
 # Widen only on recent work, bounded by distinct live roots and verified persisted images.
 total=d.execute("select count(distinct ns) from image24 where b=? and ns!=node",(b,)).fetchone()[0]
 cap=min(8,2+good,2+total)
 if policy25.memory()<24:cap=min(2,cap)
 return cap,None

def kh30slots(d,blocked):
 b=fix53.KH
 if set(KHPAST30)!=blocked or time.time()-lane.base[b]['cool']<1800:return 0,None
 if d.execute("select 1 from w2_op where b=? and rowid>162200 and state not in ('SENT','RECEIVED','SETTLED')",(b,)).fetchone():return 0,None
 if not policy25.permitted(d,b,KH30[0]):return 0,None
 ok=d.execute('''select 1 from image24 i join native_gate215 g using(b,ns,node) join task23_native m using(b,ns,node)
 join w2_op w on w.j=m.tail where i.b=? and i.ns=? and i.node!=i.ns and i.sha=g.image and g.proof=m.proof and w.rowid>162200
 and i.blob is not null and w.state='SETTLED' and w.http=200 and w.seq=1 and w.hold=0''',(b,KH30[0])).fetchone()
 return (2,None) if ok else (1,KH30[0])

def verified30(db,operation,provider,transport):
 rows=db.execute('''select o.response_sha,o.req_sha from w2_op o join px_receipt p on p.k=o.j and p.oid=o.id
 where o.j=? and o.state=? and o.http=200 and o.hold=0 and o.seq=1 and p.processed=? and p.sha=o.response_sha and o.provider=? and o.estimated>0''',(operation,'SETTLED','SETTLED',provider)).fetchall()
 assert len(rows)==1 and rows[0][1]==H(transport)
 return rows[0]

def local30(d,b,ns,node):
 if (b,ns,node)!=FAIL30[:3]:return False
 if [tuple(z)for z in d.execute('select * from failure24 where b=? and ns=?',(b,ns))]!=[FAIL30]:return False
 if d.execute("select 1 from w2_op o join call23_native c on o.j=c.op where c.ns=? and c.b=? and o.state not in ('SETTLED','SENT','RECEIVED')",(ns,b)).fetchone():return False
 for table in ('retry37_hold','recovery36_hold'):
  if [tuple(z)for z in d.execute('select * from '+table+' where b=? and ns=?',(b,ns))]!=[FAIL30]:return False
 return [tuple(v) for v in d.execute('''select c.ordinal,o.id,o.j,o.req_sha,o.response_sha,o.provider,c.previous from call23_native c
 join w2_op o on o.j=c.op join px_receipt p on p.oid=o.id and p.k=o.j and p.sha=o.response_sha and p.processed='SETTLED'
 where c.b=? and c.ns=? and c.node=? and c.ordinal<=4 and c.wire=o.req_sha and o.http=200 and o.state='SETTLED' and o.hold=0 and o.seq=1 and o.estimated>0 order by c.ordinal''',(b,ns,node))]==PRIOR30
