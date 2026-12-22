"""Review excerpts. Deployment globals, run records and entry points omitted."""

import json,copy

from pathlib import Path

import compat26 as c

from tm_admission import preview as original

from tm_callback import sha

def basepreview(group,payload):
 env=original(group,payload)
 if group!=GROUP:return env
 wire=dict(env['wire'])
 if payload.get('response_format'):assert wire.pop('top_k')==20
 wire=c.candidate(group,wire)
 return dict(env,wire=wire,wire_sha=sha(wire),policy=VERSION)

def pinned(d):
 for k,q,s,ns,at,http,state,seq in rows:
  if (http,state,seq)!=(400,'QUARANTINED',1):return False
  if not d.execute("""select 1 from w2_op o join px3_bind x on o.j=x.k where o.b=? and o.j=? and o.req_sha=? and o.response_sha=? and json_extract(x.meta,'$.ns')=? and o.sent=? and o.http=400 and o.state='QUARANTINED' and o.seq=1""",(GROUP,k,q,s,ns,at)).fetchone():return False
 return True

def unmodified(w):
 # Frozen TransMem Pydantic objects originally omit additionalProperties.
 v=copy.deepcopy(w)
 fmt=v['text']['format']
 def undo(sc):
  if sc.get('type')=='object' or 'properties' in sc:
   assert sc.pop('additionalProperties') is False
  for group in ('properties','$defs'):
   for child in sc.get(group,{}).values():undo(child)
  for group in ('oneOf','allOf','anyOf','prefixItems'):
   for child in sc.get(group,[]):undo(child)
  if 'items' in sc:undo(sc['items'])
 undo(fmt['schema'])
 assert c.candidate(GROUP,v)==w
 return dict(v,top_k=20)

def record(d,x,wire):
 if x['group']!=GROUP:return
 assert x['ns'] not in excluded and x['sha']==sha(wire) and x['sha'] not in prior and 'top_k' not in wire
 changed=x['role']=='writer' and x['limit']==8192
 orig=before(wire) if changed else wire
 assert sha(orig) not in prior and sha({k:v for k,v in orig.items() if k!='top_k'}) not in prior
 d.execute('insert into tm25_protocol values(?,?,?,?,?,?)',(x['op'],x['ns'],(VERSION+'.V30.edge_union' if wire.get('text',{}).get('format')==PACK30 else VERSION),sha(orig),x['sha'],int(changed)))

def valid(d,x):
 if x['group']!=GROUP:return True
 return x['ns'] not in excluded and x['sha'] not in prior and bool(d.execute(
  'select 1 from tm25_protocol where k=? and ns=? and version in (?,?) and wire=? and removed=?',
  (x['op'],x['ns'],VERSION,VERSION+'.V30.edge_union',x['sha'],int(x['role']=='writer' and x['limit']==8192))).fetchone())

from copy import deepcopy

from itertools import product

def convert(wire):
    if 'top_k' in wire:raise ValueError('expect approved no-top-k transport')
    out=deepcopy(wire)
    fmt=out['text']['format']
    if fmt['type']!='json_schema' or fmt['name']!='ExtractedEdges':raise ValueError('scope')
    sc=fmt['schema']
    edge=sc['$defs']['Edge']
    if set(sc['$defs'])!={'Edge'} or sc['properties']['edges']['items']!={'$ref':'#/$defs/Edge'}:raise ValueError('ref')
    if set(edge)!={'type','title','properties','required','additionalProperties'} or edge['type']!='object' or edge['additionalProperties'] is not False:raise ValueError('closed object required')
    if set(edge['required'])!=MUST or len(edge['required'])!=3 or set(edge['properties'])!=MUST|set(OPT):raise ValueError('drift')
    branches=[]
    for mask in product((True,False),repeat=3):
        take=MUST|{k for k,on in zip(OPT,mask) if on}
        props={k:v for k,v in edge['properties'].items() if k in take}
        branches.append(dict(edge,properties=props,required=list(props)))
    sc['$defs']['Edge']={'anyOf':branches}
    return out

def preview(group,payload):
 env=basepreview(group,payload)
 if group!=GROUP:return env
 w=env['wire'];fmt=w.get('text',{}).get('format',{})
 if fmt.get('name')=='ExtractedEdges':
  if fmt==BASE31:w=convert(w)
  if not equivalent32(w['text']['format']):raise ValueError('EDGE_SCHEMA_DRIFT')
 return dict(env,wire=w,wire_sha=sha(w),policy=VERSION)

def before(w):
 fmt=w['text']['format']
 if fmt.get('name')=='ExtractedEdges':
  if not equivalent32(fmt):raise ValueError('EDGE_REVERSE_DRIFT')
  w=copy.deepcopy(w);w['text']['format']=copy.deepcopy(BASE31)
 return unmodified(w)

def equivalent32(fmt):
 # Check an isolated copy. Never reorder the transmitted request or relax the required set.
 check=copy.deepcopy(fmt)
 try:
  for item in check['schema']['$defs']['Edge']['anyOf']:
   if not isinstance(item['required'],list):return False
   item['required']=sorted(item['required'])
 except (KeyError,TypeError):return False
 return check==ALT31

def preview(group,payload):
 env=oldpreview30(group,payload)
 if group!=GROUP:return env
 w=env['wire'];fmt=w.get('text',{}).get('format',{})
 if fmt.get('name')=='EdgeDuplicate':
  if fmt not in (DUP30,PACK30):raise ValueError('DUPLICATE_SCHEMA_DRIFT')
  w=copy.deepcopy(w);w['text']['format']=copy.deepcopy(PACK30)
  return dict(env,wire=w,wire_sha=sha(w))
 return env

def before(w):
 if w.get('text',{}).get('format')==PACK30:
  w=copy.deepcopy(w);w['text']['format']=copy.deepcopy(DUP30)
 return oldbefore30(w)

def unpack30(text):
 # This transport envelope only represents the two original field-presence cases.
 o=json.loads(text,object_pairs_hook=c.unique)
 if type(o)!=dict or set(o)!={'result'} or type(o['result'])!=dict:raise ValueError('DUPLICATE_WRAPPER')
 v=o['result']
 if set(v) not in ({'contradicted_facts','duplicate_facts'},set(DUP30['schema']['properties'])):raise ValueError('DUPLICATE_FIELDS')
 if 'fact_type' in v and type(v['fact_type'])!=str:raise ValueError('DUPLICATE_TYPE')
 for k in ('duplicate_facts','contradicted_facts'):
  if type(v[k])!=list or any(type(i)!=int for i in v[k]):raise ValueError('DUPLICATE_VALUES')
 return json.dumps(v,ensure_ascii=False,separators=(',',':'))
