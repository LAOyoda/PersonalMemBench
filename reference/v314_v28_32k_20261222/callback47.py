"""Review excerpts. Deployment globals, run records and entry points omitted."""

from journal26 import bind,status,ancestry,commit,check,digest,A,PINS

class Halt(Exception):pass

class Pending:
 def __init__(self,f,context,route,node,prior,transaction,enqueue,handback,ro=None):
  self.ro=ro or transaction
  check(route.b in PINS and route.plan['approval']==A and node in route.plan['events'])
  self.f=f;self.c=context;self.r=route;self.node=node;self.prior=prior
  self.tx=transaction;self.enqueue=enqueue;self.verify=handback
  self.ns=route.plan['events'][node][1]
  self.inv=[];self.applied=[];self.stopped=False;self.tickets=set()
  with self.ro()as d:self.tail=ancestry(d,route,node,prior)
 def invoke(self,inv):
  """Each callback binds before queue insertion, never holds SQLite while waiting on HTTP."""
  if self.stopped:raise Halt('closed branch')
  self.stopped=True
  slot=len(self.inv)+1
  with self.tx()as d:
   x,w=bind(d,self.f,self.c,self.r,self.node,self.prior,self.tail,slot,inv)
   if self.r.tm:
    import guard47
    guard47.bind(d,x,self.prior,inv)
   state=status(d,x)
  if state=='BOUND':
   with self.ro() as d:
    q=d.execute('select state from px32_queue where k=?',(x['op'],)).fetchone()
    check(q and q[0] in ('READY','SENT','DONE'))
  if state in ('BOUND','NEW'):
   check(self.enqueue(x,w)==x['op'])
  elif state!='RECEIPT':raise Halt('no new send for unresolved operation')
  with self.ro()as d:
   if status(d,x)!='RECEIPT':raise Halt('wait for settlement without replay')
   evidence=self.verify(self.f,d,x,w,self.f.Third.phase,x['tag'][-1])
   check(evidence['receipt_id'] not in self.tickets and evidence['request_sha']==x['sha'] and evidence['amount_nano']>0)
  self.tickets.add(evidence['receipt_id'])
  self.applied.append(digest([x['tag'][-1],x['sha'],evidence['text']]))
  self.inv.append(inv);self.tail=x['op'];self.stopped=False
  return evidence
 def graphiti(self,task):
  check(self.r.b.endswith('__graphiti'))
  v=self.invoke(task)
  return dict(op=task['op'],binding=task['binding'],status=v['state'],http=v['http'],valid=True,proof=v['proof'],
              body=v['text'],body_sha=digest(v['text']),request_sha=v['request_sha'],response_sha=v['response_sha'],
              input=v['input_tokens'],output=v['output_tokens'],nano=v['amount_nano'])
 async def transmem(self,key,payload):
  check(self.r.tm)
  v=self.invoke(dict(key=key,source=payload))
  return dict(key=key,request=digest(payload),state=v['state'],http=v['http'],receipt=v['receipt_id'],
              finish='stop',model=payload['model'],text=v['text'],input=v['input_tokens'],output=v['output_tokens'],estimated_nano=v['amount_nano'])
 def hindsight(self,op,payload):
  check(self.r.b.endswith('__hindsight'))
  phase=self.r.plan['events'][self.node][2]+1
  v=self.invoke(dict(op=op,native=payload,phase=phase))
  # Local OpenAI SDK expects a chat view. Preserve the unaltered Responses body in the ledger.
  import zlib,json,hashlib
  with self.tx()as d:
   raw,=d.execute('select raw from w2_op where j=? and provider=?',(self.tail,v['receipt_id'])).fetchone()
   body=zlib.decompress(raw)
   check(hashlib.sha256(body).hexdigest()==v['response_sha'])
   raw=json.loads(body);u=raw['usage']
   check(raw['id']==v['receipt_id'] and raw['model']==payload['model'] and raw.get('status')=='completed')
   check((u['input_tokens'],u['output_tokens'])==(v['input_tokens'],v['output_tokens']))
   chat=dict(id=raw['id'],model=raw['model'],choices=[dict(index=0,message=dict(role='assistant',content=v['text']),finish_reason='stop')],
             usage=dict(prompt_tokens=v['input_tokens'],completion_tokens=v['output_tokens'],total_tokens=v['input_tokens']+v['output_tokens']))
   return dict(content=v['text'],provider_body=chat,conversion='local_sdk_view',original_response_sha=v['response_sha'])
 def finish(self,after,cold,pending,db,index):
  if self.stopped:raise Halt('closed branch')
  self.stopped=True
  with self.tx()as d:
   return commit(d,self.f,self.c,self.r,self.node,self.prior,self.inv,self.applied,after,cold,
                pending=pending,index_committed=index,db_committed=db,handback=self.verify)
