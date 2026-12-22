"""Review excerpts. Deployment globals, run records and entry points omitted."""

import hashlib, json, re, sqlite3

from dataclasses import dataclass

def sha_text(x):
    return hashlib.sha256(x.encode()).hexdigest()

def unique(items):
    v=dict(items)
    if len(v)!=len(items): raise ValueError('duplicate key')
    return v

def invalid(x): raise ValueError('non-JSON number')

def mem0(obj, allowed):
    if type(obj)!=dict or set(obj)!={'memory'} or type(obj['memory'])!=list:
        raise ValueError('envelope')
    for i,f in enumerate(obj['memory']):
        if type(f)!=dict or not {'id','text','attributed_to'}<=set(f)<= {'id','text','attributed_to','linked_memory_ids'}:
            raise ValueError('item')
        if f['id']!=str(i) or type(f['text'])!=str or not f['text'].strip() or f['attributed_to'] not in ('user','assistant'):
            raise ValueError('identity or text')
        links=f.get('linked_memory_ids',[])
        if type(links)!=list or any(type(k)!=str or k not in allowed for k in links) or len(set(links))!=len(links):
            raise ValueError('link')
    return 'NO_FACTS' if not obj['memory'] else 'VALIDATED'

@dataclass(frozen=True)
class Contract:
    method:str
    native:object
    schema:object
    frozen:object

def evaluate(raw, contract, allowed=(), *, disposition='completed', trusted=False):
    # Caller must supply a separately verified transport, model, accounting and checkpoint.
    log=dict(method=contract.method,raw=raw,raw_sha=sha_text(raw) if isinstance(raw,str) else None,
             native=None,exception=None,normalized=None,normalized_sha=None,parsed=None,
             level=3,rule='ISOLATE',result='ISOLATE')
    if not trusted or disposition!='completed' or not isinstance(raw,str):
        log['result']='INFRASTRUCTURE' if disposition in ('timeout','unknown') else 'ISOLATE'
        return log
    match=re.fullmatch(r'[ \t\r\n]*\x60{3}(?:json)?[ \t]*\r?\n(.+?)\r?\n\x60{3}[ \t\r\n]*',raw,re.S)
    for tier,body in [(0,raw)]+([(1,match[1])] if match else []):
        try:
            native=contract.native(body)
            if not tier:log['native']=native
            x=json.loads(body,object_pairs_hook=unique,parse_constant=invalid)
            state=contract.schema(x,allowed)
            if contract.frozen(body)!=x or native!=x: raise ValueError('parser disagreement')
            log.update(level=tier,rule='MEM0_FENCE_01' if tier else 'NATIVE',result=state,
                       normalized=body,normalized_sha=sha_text(body),parsed=x)
            return log
        except (ValueError,KeyError,TypeError,AttributeError,IndexError) as exc:
            log['exception' if not tier else 'repair_exception']=type(exc).__name__
    log.update(level=2,rule='NO_LOSSLESS_RULE',result='FAILED_PENDING_ROLLBACK')
    return log

def mark_failed(db,ns,ordinal,prior,request,response,checkpoint,restored,assessment,*,clean,price_nano):
    """Scratch ledger only. No production SQL. Charge evidence by reference, never settle again."""
    if (assessment.get('level')!=2 or assessment.get('result')!='FAILED_PENDING_ROLLBACK'
        or not clean or checkpoint!=restored or ordinal!=prior+1 or type(price_nano)!=int or price_nano<0
        or not ns or not all(re.fullmatch('[0-9a-f]{64}',h) for h in (request,response,checkpoint))):
        raise ValueError('unsafe cursor')
    db.execute('create table if not exists detached(ns,position,committed,req unique,resp unique,checkpoint,cost_reference,state,primary key(ns,position))')
    data=(ns,ordinal,prior,request,response,checkpoint,price_nano,'WRITE_FAILED_NO_CHANGE')
    with db:
        db.execute('begin immediate')
        old=db.execute('select * from detached where ns=? and position=?',data[:2]).fetchone()
        if old is None:db.execute('insert into detached values(?,?,?,?,?,?,?,?)',data)
        elif tuple(old)!=data:raise ValueError('conflicting replay')
    return old is None
