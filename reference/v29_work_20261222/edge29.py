"""Review excerpts. Deployment globals, run records and entry points omitted."""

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

def test(w):
    from jsonschema import Draft202012Validator as J
    x=convert(w)
    def get(obj):return J(obj['text']['format']['schema'])
    a,b=get(w),get(x)
    for v in [a,b]:J.check_schema(v.schema)
    num=0
    for f,i,j in product(('omit','',None,17),('omit','time',None,1),('omit','end',None,[])):
        e={'relation_type':'LIKES','source_entity_id':2,'target_entity_id':1}
        e.update({k:v for k,v in zip(OPT,[f,i,j]) if v!='omit'})
        for u in [e,dict(e,extra=False),dict(e,target_entity_id=None),{k:v for k,v in e.items() if k!='relation_type'}]:
            obj={'edges':[u]}
            assert a.is_valid(obj)==b.is_valid(obj)
            num+=1
    assert all(x[k]==w[k] for k in w if k!='text')
    return num
