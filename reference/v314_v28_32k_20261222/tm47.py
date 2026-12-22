"""Review excerpts. Deployment globals, run records and entry points omitted."""

from pathlib import Path

import os,sys,hashlib,json,subprocess,types,shutil

def run(ctx):
 D=ctx['D'];A=D.parent/'v22_32k_20261219'
 # Reuse the tested tokenizer, BGE-M3 pipe and Neo4j environment with the pinned source.
 z=(A/'neo22.py').read_text()
 env=dict(__file__=str(D/'actor24.py'))
 exec(z[:z.index('def call(obj):')],env)
 s=env['s']
 start=s.index(' schema_totals=')
 end=s.index(' async def openone():')
 s=s[:start]+""" async def native_call(key,w):
  role=(w.get('response_format')or{}).get('json_schema',{}).get('name','refresh')
  if role=='EdgeDuplicate':
   edge=__import__('contextvars')._op47.get()
   assert edge and len(edge)==6 and all(type(i)==int and i>=0 for i in edge[:2])
   return rpc('invoke',inv=dict(key=key,source=w,edge=H(edge)))
  return rpc('invoke',inv=dict(key=key,source=w))
"""+s[end:]
 s=s.replace("m.namespace='tm_test'","m.namespace=ns").replace("model='mock',small_model='mock'","model=model,small_model=model").replace("GatewayOnly(mock,'mock','mock',","GatewayOnly(native_call,b,model,")
 s=s[:s.index(' m=await openone()')]+"""
 from transmem.memory import Topic
 async def open_image(doc):
  a=await openone()
  if doc:
   v=doc['state'];a.topics=[Topic(**t) for t in v['topics']]
   a.events=v['events'];a.buffer=v['buffer'];a.created_transitions=v['transitions']
  await a.graph.driver.execute_query('CALL db.awaitIndexes(60)')
  return a
 async def snap(a,h):return await watch47('Neo4j_export',snapshots.export,uri,ns,checkpoint(a),h)
 async def rank(a,query):
  anchors,transitions,paths=await a.retrieve(query)
  return [[f"[{kind}; {'PAST' if rec.get('invalid_at') else 'CURRENT'}; {rec.get('valid_at') or 'time unknown'}] {rec['fact']}" for kind,records in [('FACT',anchors),('TRANSITION',transitions)] for rec in records]]
 m=await open_image(None);active=None
 try:
  while True:
   req=next_action()
   if not req:break
   doc=restored(req)
   if doc and active!=req['prior']:
    await m.graph.close()
    # Only the private ephemeral Neo4j started inside this actor. Never operate on an existing DB.
    assert uri=='bolt://127.0.0.1:'+str(port)
    async with AsyncGraphDatabase.driver(uri,auth=None)as owned:
     await owned.execute_query("MATCH (n) DETACH DELETE n")
    await watch47('Neo4j_restore',snapshots.restore,uri,doc,ns,req['prior'])
    m=await open_image(doc)
   chain=doc['receipts'] if doc else sha([])
   state=await snap(m,chain)
   if doc:assert H(state)==req['prior']
   prior=H(state);idx=req['index']
   if req['kind']=='read':
    assert len(m.events)==idx
    x=await rank(m,req['query']);assert H(await snap(m,chain))==prior
    await m.graph.close();m=await open_image(doc)
    y=await rank(m,req['query']);assert x==y and H(await snap(m,chain))==prior
    rpc('rank',rows=x,cold=y,image=prior);active=prior;continue
   if req['kind']=='write':
    assert len(m.events)==idx-1 and req['event']['timestamp']
    cc=m.client.client;cc.node=req['node'];cc.prior=prior;cc.rows=[]
    await watch47('ingest_incl_http',m.ingest,req['event'],idx-1)
    chain=cc.proof();assert cc.rows and len(m.events)==idx
    state=await snap(m,chain)
   await m.graph.close();m=await open_image(state)
   assert H(await snap(m,chain))==H(state)
   active=H(state);record(state)
 finally:await m.graph.close()
"""+s[s.index('with tempfile.TemporaryDirectory(dir=work22)'):]
 s=s[:s.index('  proof=asyncio.run(full(uri))')]+'  asyncio.run(full(uri))\n'
 s=s.replace(' sys.path.insert(0,tmp)','\n p=td/\'graphiti_core/utils/maintenance/edge_operations.py\'\n a=p.read_text()\n t=\'        edges.append(edge)\\n        logger.debug(\'\n assert a.count(t)==1\n a=a.replace(t,"        import contextvars as _cv\\n        _cv._edge_map47[edge.uuid]=[source_node_idx,target_node_idx,edge.name,edge.fact,edge_data.valid_at,edge_data.invalid_at]\\n"+t)\n t=\'    llm_response = await llm_client.generate_response(\\n        prompt_library.dedupe_edges.resolve_edge(context),\'\n assert a.count(t)==1\n a=a.replace(t,"    import contextvars as _cv\\n    _cv._op47.set(_cv._edge_map47.get(extracted_edge.uuid))\\n"+t)\n import contextvars as _cv\n _cv._edge_map47={}\n _cv._op47=_cv.ContextVar(\'native_edge\',default=None)\n p.write_text(a)\n'+' sys.path.insert(0,tmp)')
 runner=z[z.index('def call(obj):'):].replace("str(D/'bge22.py')","str(A/'bge22.py')").replace("pipe=Pipe(),work22=D","pipe=Pipe(),work22=D,**inject")
 runner=runner.replace('values=call(q)',"t47=__import__('time').monotonic_ns();values=call(q);print('STAGE47','BGE',__import__('time').monotonic_ns()-t47,flush=True)")
 s="\nimport time as time47\nasync def watch47(tag,fn,*args):\n t=time47.monotonic_ns()\n try:return await fn(*args)\n finally:print('STAGE47',tag,time47.monotonic_ns()-t,flush=True)\n"+s
 inject={k:ctx[k]for k in ('rpc','next_action','restored','record','H','model','b','ns')}
 exec(runner,dict(env,s=s,D=D,A=A,inject=inject))
