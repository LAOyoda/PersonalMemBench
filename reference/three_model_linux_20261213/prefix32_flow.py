"""Review excerpts. Deployment globals, run records and entry points omitted."""

import json,sqlite3,zlib,time,threading,concurrent.futures as cf

from pathlib import Path

from contextlib import closing

from protocol import must,digest,canonical,hashbytes,parse_prediction

from prefix32 import PIN,RS,RH,RF

import wave2_live as w,capacity15 as cap,cash_v8 as cash

import policy10, bounded10, risk_limits10

from functools import lru_cache

import prefix32 as pl, prefix32_ledger as ld

from pmbench.memory import text

from types import SimpleNamespace

def jobq21(x,k):
    # w2_job indexes logical work by (group, question); the old answer must stay immutable.
    if x.get('role')=='reader' and x.get('group') in AC and x.get('tag',[])[-1:]==[V21]:
        must(x['tag']==['reader',x['q'],V21] and x['op']==k==key3(x['ns'],x['tag']),'V21_JOB_BIND')
        return V21+'/'+x['q']
    return x.get('q',k)

class ThirdLedger(ld.Queue):
    def checkpoint(self,db,key,oid):
        # Called only in the same transaction as a validated W2 terminal receipt.
        must(db.in_transaction,'TRANSACTION')
        x=self.nodes[key]
        wire,pre=self.prepare(db,key)
        row=db.execute("""select o.pre,o.req_sha,o.response_sha,o.cp_sha,o.raw,o.wire,j.cp,o.provider,o.seq
          from w2_op o join w2_job j on o.j=j.id where o.id=? and j.id=? and j.p=? and j.b=? and j.q=?
          and o.p=j.p and o.b=j.b and o.role=? and o.seq in (1,2) and j.seq=o.seq
          and o.state='SETTLED' and o.hold=0 and o.http=200 and o.estimated is not null and j.proof=o.cp_sha""",
          (oid,key,x['model'],x['group'],jobq21(x,key),x['role'])).fetchone()
        must(row and row[0]==pre and row[1]==digest(wire)==hashbytes(zlib.decompress(row[5])),'OP_BIND')
        raw=zlib.decompress(row[4]);r=json.loads(raw)
        must(hashbytes(raw)==row[2] and row[7] and r['id']==row[7] and row[3]==digest([key,row[8],oid,row[2],row[6]]),'RECEIPT_PROOF')
        must(r.get('model') in ({wire['model'],'deepseek-v4-pro-0813'} if x['model']=='deepseek' else {wire['model']}) and r.get('usage') and not r.get('error'),'RECEIPT')
        import wave2_live as w
        must(w.provider_id(r) and not w.envelope_fault(r),'ENVELOPE')
        options=dict(mem0_wave2=True)
        if x['model']=='gpt':
            options.update(allow_explicit_null=w.core.null_writer_phase.bound(db,oid,row[1]))
            if x['role']=='writer':options.update(expected_instructions=None)
        if key in SM_ALL24:body=validate23(x,wire,r,options,self.c.tok)
        elif x['group'] in PG215 or x['group'] in N24:
            if x['group']==off28.DS and x['ns'] in off28.ALLOWED:
                route=one(db,'select metadata from w2_op where id=?',oid)[0]
                must(route in (off28.VERSION,fb30.TAG),'UNBOUND_ROUTE')
                if route==off28.VERSION:off28.audit(db,oid,wire,x['role'])
                options['relay30']=route==fb30.TAG
            body=pg_validate218(x,wire,r,options,self.c.tok)
        elif x['model']=='deepseek':
            sent=zlib.decompress(row[5])
            if x['role']=='reader':
                w.ds_visible163('reader',sent,raw,200,row[1],row[2],self.c.tok)
            elif x['group']=='deepseek__mem0_oss':
                w.ds_receipt16({'b':'md16'},wire,r,w.chat.usage(r),self.c.tok)
            elif x['group'] in PG215:
                inspect201('pg215',x['tag'],'writer',sent,raw,200,row[1],row[2],self.c.tok,set())
            elif x['group'] in AC|PROFILES:
                inspect201('ad' if x['group'] in AC else 'pr',x['method_op'],'writer',sent,raw,200,row[1],row[2],self.c.tok,set())
            else:
                alias='ad' if x['group']=='deepseek__amem' else 'sd'
                w.inspect152(alias,x['method_op'],'writer',sent,raw,200,row[1],row[2],self.c.tok,set())
            body=r['choices'][0]['message']['content']
        else:body=w.core.check_response(x['model'],x['role'],r,x['limit'],tokenizer=self.c.tok,**options)
        must(body.strip(),'EMPTY')
        ans=None
        if x['role']=='writer':
            value=body
            must(not db.execute('select 1 from w2_answer where j=?',(key,)).fetchone(),'ANSWER_WRITE')
        else:
            value=body
            must(db.execute('select 1 from w2_answer where j=? and oid=? and proof=? and answer=?',(key,oid,row[3],value)).fetchone(),'ANSWER')
            ans=digest([self.phase,x['group'],x['q']]+([V21] if x['tag'][-1]==V21 else []))
        must(row[6]==value,'CONTENT')
        record=[key,self.phase,x['ns'],x['role'],pre,value,row[2]]
        db.execute('insert into px32 values(?,?,?,?,?,?,?,?,?)',(*record,digest(record),ans))
        return digest(record)

import os,subprocess,tempfile,base64,shutil,traceback

from contextlib import contextmanager

from protocol import MODELS

def file3(f,h):
    raw=f.read_bytes()
    must(__debug__ and not f.is_symlink() and hashbytes(raw)==h,'BATCH3_PIN')
    return raw

import inspect

from wave2_live import v12,chat,visible,provider_id,envelope_fault,pilot_limit

def inspect201(batch,method_op,role, sent, raw, status, req_sha, raw_sha, tok, already_seen):
    must(status==200, "HTTP")
    must(role=='writer','ROLE')
    must(hashbytes(sent)==req_sha and hashbytes(raw)==raw_sha,"SHA")
    w=json.loads(sent)
    must(role=="writer" and valid201(batch,w,method_op), "CONFIG")
    v=json.loads(raw)
    fault=envelope_fault(v)
    must(not fault, fault or "ERROR_ENVELOPE")
    rid=provider_id(v)
    must(rid and rid not in already_seen,"PROVIDER_ID")
    must(v.get("model") in v12.ds.RETURN_IDS, "MODEL_DRIFT")
    must(v.get("status") in (None,"completed") and v.get("finish_reason") in (None,"stop")
         and v.get("incomplete_details") is None, "INCOMPLETE")
    must(v.get("reasoning_effort") in (None,"none") and
         v.get("thinking") in (None,{"type":"disabled"}),"PARAMETER_DRIFT")
    u=chat.usage(v)
    must(u['output_tokens']<=w['max_tokens'],'WRITER_LENGTH')
    if 'temperature' in v:must(v['temperature'] in (None,w['temperature']),'P152_TEMP')
    choices=v.get("choices")
    must(isinstance(choices,list) and len(choices)==1 and isinstance(choices[0],dict),"CHOICE")
    choice=choices[0]
    msg=choice.get("message")
    must(isinstance(msg,dict) and choice.get("finish_reason")=="stop","FINISH")
    det=v["usage"].get("completion_tokens_details")
    must(det is None or isinstance(det,dict),"DETAILS")
    counts=[a["reasoning_tokens"] for a in (det or {},v["usage"],v) if a.get("reasoning_tokens") is not None]
    must(all(type(x) is int and x==0 for x in counts)
         and not any(a.get(k) for a in (v,choice,msg) for k in ("reasoning_content","reasoning_details","thinking_content"))
         and not any(a.get(k) for a in (choice,msg) for k in ("reasoning","thinking")), "REASONING_CONFLICT")
    # Full dual-parameter equality was checked above. Reuse all original structural,
    # visible text, cap, finish and parse checks through a temporary validation view.
    view=chat.request(w["messages"],v12.ds.CAP[role])
    text=visible.check(dict(v,model=v12.ds.MODEL),role,view,u,parse_prediction,tok)
    return dict(phase=v12.ds.PHASE,group=v12.ds.GROUP,request_sha=req_sha,response_sha=raw_sha,
                model=v["model"],provider=rid,visible=tok.count(text),
                input=u["input_tokens"],output=u["output_tokens"],
                explicit_reasoning_tokens=counts[0] if counts else None,
                reasoning_content_returned=False,group_disabled_confirmed_by_user=True,
                request_attestation="REASONING_UNVERIFIED",body_sha=hashbytes(text.encode()))

def valid201(b,w,method_op):
    if b=='pg215':return valid_pg215('deepseek',w,method_op)
    if b=='pr':return canonical(w)==canonical(v12.ds.wire_for(w['messages'],'writer'))
    x=v12.ds.wire_for(w['messages'],'writer')
    if b=='ad':x.update(max_tokens=pilot_limit(b,method_op),response_format=FORMATS[method_op.split('/')[-2]])
    elif b=='sd' and w['temperature'] in (.1,.2,.3):x['temperature']=w['temperature']
    else:return False
    return canonical(x)==canonical(w)

from pmbench.section import OPEN,CLOSE,serialize

import re

def check(ok):
 if not ok:raise ValueError('invalid profile event')

class Profile:
 def __init__(self,k,C):
    self.C=C
    self.k=k;self.events=C.events(k)
    self.ns=digest(['profile-candidate163',k,C.meta[k[2]]['visible_history_sha256']]);self.history=[];self.last=digest([self.ns,0])
 def apply(self,i,items):
    check(type(i)==int and i==len(self.history)+1 and i<=len(self.events) and type(items)==list)
    active=self.active(i)
    for it in items:
        check(isinstance(it,dict) and set(it)=={'field','value','evidence','end_exclusive','replaces'})
        f=it['field'];check(f in ('identity','preference','constraint','goal','relationship','routine','event'))
        check(all(type(it[key])==str and it[key].strip() for key in ['value','evidence']))
        check(it['evidence'] in canonical(self.events[i-1]) and it['value'] in it['evidence'])
        until=it['end_exclusive'];check(until is None or type(until)==int and until>i)
        old=it['replaces'];check(isinstance(old,list) and len(set(old))==len(old))
        for rid in old:check(active.pop(rid)['field']==f)
    rec=[i,digest(self.events[i-1]),json.loads(canonical(items))]
    state=digest([self.last,rec]);self.history.append(rec);self.last=state
 def active(self,i):
    out={}
    for j,ref,items in self.history:
        if j>i:break
        for z,it in enumerate(items):
            for key in it['replaces']:out.pop(key,None)
            if it['end_exclusive'] is None or it['end_exclusive']>i:out[f'{j}.{z}']=it
    return out
 def restore(self,snapshot):
    ns,log,h=snapshot;check(ns==self.ns)
    replica=Profile(self.k)
    for i,ref,items in log:
        check(ref==digest(self.events[i-1]));replica.apply(i,items)
    check(h==replica.last)
    self.history,self.last=replica.history,h
 def pack(self,chunks):
    hybrid='hybrid' in self.k[1];tok=self.C.tok;cap=512 if hybrid else 1024
    units=list(reversed(list(self.active(len(self.history)).items())))
    a='Profile:\n';tail='\n\n' if hybrid else CLOSE
    kept=0
    for key,item in units:
        line=f"[{key}] "+item['field']+' ['+item['basis']+'] '+item['value']+'\n'
        if tok.count(OPEN+a+line+tail)>cap:continue
        a+=line;kept+=1
    if hybrid:a+=tail
    check(tok.count(OPEN+a+('' if hybrid else CLOSE))<=cap)
    if not hybrid:return a,kept
    b='Retrieved history:\n';source='\n\n'.join(chunks)
    for n in range(512, -1,-1):
        full=b+(tok.prefix(source,n) if n else '')
        if tok.count(full+CLOSE)<=512 and tok.count(serialize(a+full))<=1024:return a+full,kept
    raise ValueError('packing')

def reject_dups(pairs):
 check(len(dict(pairs))==len(pairs));return dict(pairs)

class Proposed(Profile):
 def __init__(self,k,C):
    super().__init__(k,C);self.ns=digest(['163-offline-inferred-v1',self.ns,digest(PROMPT)]);self.last=digest([self.ns,0])
 def active(self,i):
    out={}
    for j,_,seq in self.history:
        if j>i:break
        for pos,it in enumerate(seq):
            for old in it['replaces']:out.pop(old,None)
            end=it['end_exclusive']
            if end is None or i<end:out[f'{j}.{pos}']=it
    return out
 def update(self,i,raw):
    check(type(i)==int and i==len(self.history)+1 and i<=len(self.events))
    check(self.C.tok.count(raw)<=4096)
    items=json.loads(raw,object_pairs_hook=reject_dups);check(type(items)==list)
    active=self.active(i);ev=self.events[i-1]
    for x in items:
        check(type(x)==dict and set(x)=={'field','value','basis','source','evidence','replaces','end_exclusive'})
        check(x['field'] in SCHEMA and x['basis'] in ('inferred','explicit'))
        check(all(type(x[key])==str and x[key].strip() for key in ['value','evidence']))
        check(not any(ord(z)<32 for z in x['value']) and not any(s in x['value'] for s in [OPEN,CLOSE]))
        j=x['source'];check(type(j)==int and 0<=j<len(ev) and ev[j]['role']=='user' and x['evidence'] in ev[j]['content'])
        if x['basis']=='explicit':check(x['value'] in x['evidence'])
        # Date-to-turn mapping has not been approved. No numeric expiry in the proposed dispatch path.
        check(x['end_exclusive'] is None)
        check(type(x['replaces'])==list)
        for key in x['replaces']:
            check(type(key)==str and key in active and active[key]['field']==x['field'] and x['basis']=='explicit')
            active.pop(key)
    rec=[i,digest(ev),items]
    state=digest([self.last,rec]);self.history.append(rec);self.last=state
 def wire(self):
    i=len(self.history)+1;ev=self.events[i-1]
    context=[dict(id=a,field=v['field'],basis=v['basis'],value=v['value']) for a,v in self.active(i).items()]
    messages=[dict(role='system',content=PROMPT),dict(role='user',content=canonical(dict(active=context,event=ev)))]
    p=self.C.wire(self.k,dict(messages=messages,max_tokens=4096))
    if self.k[0]=='deepseek':
        ds=w.v12.ds.wire_for(p['input'],'writer')
        check(ds['thinking']==dict(type='disabled') and ds['reasoning_effort']=='none')
    check(p.get('max_tokens',p.get('max_output_tokens'))==4096)
    return canonical(p).encode()

def oldgroup(b):return b[:-3] if b in AC else b

def rework201(b,k):
    if b not in AC:return False
    return k in CORRECTIONS

def correctionkeys():
    keys=set()
    for b in AC:
        for root,h in GRAPH3.items():
            ns=namespace3(b,root)
            for q in REWORK[b].intersection(h['routes']):
                keys.add(key3(ns,['reader',q]))
                for i,n in enumerate(route3(h,root,q,False)):
                    keys.add(key3(ns,['construction',n]))
                    if i:keys.add(key3(ns,['evolution',n]))
    return keys

def memidentity201(b,x):
    return digest(['V19.v1.32k',b,x['ns'],x['root'],x['prev'],x['state'],x['tag']])

def eligible_wire201(b,x,d):
    if b!='kimi__mem0_oss':return False
    # Only m12 and pilot belong to independently approved earlier protocols.
    if one(d,'select 1 from ops where req_sha=?',x['sha']):return False
    return not one(d,"select 1 from w2_op where req_sha=? and (state!='SETTLED' or (b not in ('m12','pilot','kimi__mem0_oss'))) limit 1",x['sha'])

def stage201(d):
    return one(d,'select ceiling from px201_stage order by at desc limit 1')[0]

def ramp201(d,now):
    since,limit=one(d,'select at,ceiling from px201_stage order by at desc limit 1')
    if now-since<900:return
    n,failed,occupied=one(d,"""select count(*),sum(state!='SETTLED'),sum(min(?,coalesce(received,settled,?))-max(?,sent))
            from w2_op where sent>=? and state not in ('SENT','RECEIVED')""",now,now,now-900,now-900)
    bad=one(d,"select count(*) from w2_op where sent>=? and (state='UNKNOWN' or http in (429,502,503) or reason='TimeoutError')",now-900)[0]
    new=limit
    if bad>=2:new=35 if limit==40 else 28
    elif not bad and n>=100 and failed*50<=n and occupied>900*limit*.70 and limit<40:
        if not one(d,"select 1 from px32_guard where held is not null or until_at>?",now):
            new=35 if limit==28 else 40
    if new!=limit:d.execute("insert into px201_stage values(?,?,?,?)",(now,new,n,bad))

import sys

def deps24():
    for p,h in FILES24.items():file3(V24/p,h)

import finish40,fast40

import junction42

import guard47

import compat53 as compat44

import pgrepair65

import owner64 as native24, official54 as off28, relay64 as fb30, gate38

class Block3(ValueError):pass

def require3(ok,why):
    if not ok:raise Block3(why)

def namespace3(b,root):
    item=AUTH3['groups'][oldgroup(b)];h=GRAPH3[root]
    return digest(['V20.1.amem.schema' if b in AC else 'V19.next','32k',item['panel'],item['method'],h['persona'],h['context'],root])

def route3(h,root,q,sm):
    v=h['routes'][q][int(sm)];parts=[]
    while v!=root:
        parts.append(v)
        v=h['windows'][v][0] if sm else h['nodes'][v]['parent']
    return parts[::-1]

def key3(ns,tag):return digest([P3,ns,tag])

def state3(row):
    return row and row[7]==digest(list(row[:7])) and row[5].strip()

def open21(d):
    d.execute('create table if not exists px21_amstate(b,root,node,k,image,detail,proof,primary key(b,root,node))')
    d.execute('create table if not exists px21_answer(b,q,k unique,old,req,primary key(b,q))')
    d.execute('create table if not exists px21_amhold(b,root,reason,at,primary key(b,root))')
    d.execute('create table if not exists px21_start(at real primary key,phase)')
    if not one(d,'select 1 from px21_start'):d.execute('insert into px21_start values(?,?)',(time.time(),V21))
    d.execute('create table if not exists px21_release(b,ns,q,kind,place,at,primary key(b,ns,q))')
    d.execute('create table if not exists px21_hold(b,ns,q,kind,place,at,primary key(b,ns,q))')
    d.execute('create table if not exists px21_event(k primary key,b,ns,parent,kind,image,detail,proof)')
    d.execute('create table if not exists px21_impact(b,q,k,primary key(b,q,k))')
    d.execute('create table if not exists px21_rs(k primary key,b,parent,proof)')
    d.execute('create table if not exists px21_fix(k primary key,oldkey unique,b,req,oldreq)')
    d.execute('create view if not exists px21_live as select b,ns,q,kind,place,at from px3_issue i where not exists(select 1 from px21_release r where r.b=i.b and r.ns=i.ns and r.q=i.q) union all select * from px21_hold')
    if one(d,'select 1 from px21_release'):return
    # Only the known frozen legacy exceptions qualify. Deny all network and unknown states.
    for b in PROFILES | {p+'__mem0_oss' for p in NORMAL}:
        kinds=('ValueError','JSONDecodeError') if b in PROFILES else ('STRICT_MEM0',)
        for r in d.execute('select * from px3_issue where b=?',(b,)):
            if r[3] in kinds and not one(d,'select 1 from px3_target where b=? and q=?',b,r[2]):
                d.execute('insert into px21_release values(?,?,?,?,?,?)',tuple(r))

def adverse21(d,x,im):
    tag=im.get('v21')
    if not tag:return
    k=x['op'];b=x['group'];ns=x['ns'];n=x['tag'][1]
    rec=[k,b,ns,x['prev'],tag,digest(im),canonical(im['detail'])]
    row=rec+[digest([V21,rec])]
    d.execute('insert or ignore into px21_event values(?,?,?,?,?,?,?,?)',row)
    must(tuple(one(d,'select * from px21_event where k=?',k))==tuple(row),'DECISION_DRIFT')
    if tag in ('NO_CHANGE','PARTIAL'):
        h=GRAPH3[x['root']]
        linked=[(b,q,k)for q in h['routes'] if n in route3(h,x['root'],q,False)]
        must(linked,'V21_LINK')
        d.executemany('insert or ignore into px21_impact values(?,?,?)',linked)

def valid21(d,k):
    row=one(d,"""select o.state,o.http,o.raw,o.response_sha,o.wire,o.req_sha,o.estimated,p.receipt,o.reason
          from w2_op o join px32 p on p.id=o.j join px_choice c on c.k=o.j and c.oid=o.id
          where o.j=? and o.role='writer'""",k)
    require3(row and row[0]=='SETTLED' and row[1]==200 and row[3]==row[7] and row[6]!=None and not row[8] and
             hashbytes(zlib.decompress(row[2]))==row[3] and hashbytes(zlib.decompress(row[4]))==row[5],'V21_NOT_PRICED')

def update21(o,i,raw):
    # Legacy validation is atomic. A failure may only retain independent non-mutating entries.
    def apply(v):
        try:o.update(i,v);return True
        except (ValueError,TypeError,KeyError,IndexError,AttributeError):
            require3(len(o.history)==i-1,'PARTIAL_MUTATION');return False
    if apply(raw):
        return raw,('UPDATED' if o.history[-1][-1] else 'EMPTY'),dict(kept=len(o.history[-1][-1]))
    try:items=json.loads(raw,object_pairs_hook=reject_dups)
    except ValueError:items=None
    keep=[];discard=set()
    if type(items)==list and all(type(t)==dict and t.get('replaces')==[] and t.get('end_exclusive','invalid') is None and type(t.get('field'))==str for t in items):
        import re,copy
        # An invalid related, negative or superseding item makes partial splitting unsafe.
        if not any(re.search(r'\b(no|never|not|instead|cancel|stop|replace|except|without|unless|previous|other|former|used to|change|update)\b|n.t\b|不|否|替代|以前',str(t.get('value',''))+' '+str(t.get('evidence','')),re.I) for t in items):
            for t in items:
                trial=copy.copy(o);trial.history=list(o.history)
                try:trial.update(i,canonical([t]))
                except (ValueError,TypeError,KeyError,IndexError,AttributeError):discard.add(t['field'])
                else:keep.append(t)
            keep=[t for t in keep if t['field']not in discard]
    text=canonical(keep)
    require3(apply(text),'PROFILE_UNSAFE')
    return text,('PARTIAL'if keep else 'NO_CHANGE'),dict(kept=len(keep),total=len(items)if type(items)==list else None,raw=digest(raw))

class Third(ThirdLedger):
    phase=digest([P3,'strict-native-receipt-v1'])
    def __init__(self,c):
        self.c=c;self.nodes={};self.z={};self.old=set()
        self.dir=B3/'snapshots';self.profiles211={}
    def recover(self,d,q):
        schema3(d);open21(d);native24.setup(d)
        self.blocked=set()
        w.sources152()
        for alias,b in [('sk','kimi__simplemem'),('ak','kimi__amem'),('m12','kimi__mem0_oss'),('pilot','kimi__mem0_oss'),('md16','deepseek__mem0_oss'),('sd','deepseek__simplemem'),('ad','deepseek__amem')]:
            if b=='kimi__mem0_oss':continue
            prior={r[0] for r in d.execute("select j.q from w2_job j where b=? and exists(select 1 from w2_op o where o.j=j.id)",(alias,))}
            for root,h in GRAPH3.items():
                for qid in prior.intersection(h['routes']):
                    first=route3(h,root,qid,b.endswith('simplemem'))[0]
                    self.blocked.add((b,root,first))
        self.old={r[0] for r in d.execute("select req_sha from ops union select req_sha from w2_op where b not in ("+','.join('?'*len(THIRD))+")",tuple(THIRD))}
        for k,meta,z,proof in d.execute('select * from px3_bind'):
            x=json.loads(meta)
            must(k==key3(x['ns'],x['tag'])==x['op'] and x['group'] in THIRD and x['ns']==namespace3(x['group'],x['root']) and proof==digest([x,hashbytes(z)]) and (x['sha'] not in self.old or (x['group']=='kimi__mem0_oss' and one(d,'select 1 from px201_op where k=? and id=?',k,memidentity201(x['group'],x)))),'B3_BIND')
            self.z[k]=z;q.nodes[k]=self.nodes[k]=x
            must(digest(self.build(k,''))==x['sha'],'WIRE')
    def build(self,k,prior):
        raw=zlib.decompress(self.z[k])
        must(hashbytes(raw)==self.nodes[k]['sha'],'B3_WIRE')
        return json.loads(raw)
    def parent_state(self,d,x):
        prev=x['prev']
        if prev==digest([x['ns'],'root']):link=digest([self.phase,prev])
        else:
            r=one(d,'select * from px32 where id=?',prev)
            must(state3(r) and tuple(r[1:4])==(self.phase,x['ns'],'writer'),'B3_PARENT')
            link=r[7]
        return '',digest([link,x['state'],x['sha']])
    def enqueue(self,e,b,root,tag,prev,state,wire,qid=None,method_op=None):
        ns=namespace3(b,root);k=key3(ns,tag);p,m=b.split('__')
        role='reader' if qid else 'writer'
        x=dict(op=k,model=p,group=b,ns=ns,root=root,prev=prev,limit=(wire['max_tokens'] if b in PG215.keys()|N24 and p=='deepseek' and not qid else wire['max_output_tokens']),role=role,sha=digest(wire),state=state,tag=tag)
        if b in AC and not qid:wire['text']['format']=dict(type='json_schema',**FORMATS[tag[0]]['json_schema'])
        if fresh211(x) and not qid and tag[0]=='construction':
            fmt=json.loads(canonical(wire['text']['format']))
            schema=fmt['schema']
            require3(schema['type']=='object' and set(schema['properties'])=={'keywords','tags','context'} and 'required' not in schema,'SCHEMA')
            schema['additionalProperties']=False
            fmt['strict']=False
            wire['text']['format']=fmt
        if p=='deepseek':
            if role=='reader':wire=w.v12.ds.wire_for(wire['input'],'reader')
            elif b in PG215 or b in N24:pass
            elif b in PROFILES:
                wire=w.v12.ds.wire_for(wire['input'],'writer')
                x['method_op']='profile'
            elif m=='mem0_oss':wire=w.ds16(wire['input'],0,True)
            else:
                wire=w.ds16(wire['input'],0 if b in AC or m=='amem' else wire['temperature'])
                alias='ad' if b in AC or m=='amem' else 'sd'
                if m=='amem':wire.update(max_tokens=x['limit'],response_format={'type':'json_object'})
                if b in AC:wire.update(max_tokens=x['limit'],response_format=FORMATS[tag[0]])
                require3((valid201 if b in AC else w.valid152)(alias,wire,method_op),'DS_BIND')
                x['method_op']=method_op
            require3(wire['max_tokens']==x['limit'] and wire['model']==w.v12.ds.MODEL and wire['stream']==False,'WIRE_DS')
            x['sha']=digest(wire)
        x['sha']=digest(wire)
        if qid and b in PG215:pgrepair65.confirm(sys.modules[__name__],b,ns,qid,prev,tag,state,wire)
        if qid:x['q']=qid
        else:require3((b,root,tag[1]) not in self.blocked,'PROTECTED_PILOT_NODE')
        require3(len(canonical(wire).encode())+x['limit']+(6000 if p=='gpt' else 256)<=self.c.context_limits[p],'CONTEXT_GUARD')
        require3(b in THIRD and (p=='deepseek' or (wire['model']==MODELS[p] and not wire['store'] and not wire['stream'] and
                 set(wire)<=(set('model input store temperature top_p max_output_tokens reasoning stream text'.split())|({'top_k','chat_template_kwargs'} if b in N24 and m=='transmem' and not qid else set())))) and
                 x['limit'] in ((256,) if qid else (native24.caps(m) if b in N24 else (800,1000,1200,1500,2000,2500) if b in PG215 else (1024,4096))) and (x['sha'] not in self.old or b=='kimi__mem0_oss'),'PRIOR_WIRE_OR_POLICY')
        if b in PG215:
            if not qid:require3(valid_pg215(p,wire,tag),'PG_CONFIG')
            spec_quote(e.g,x,canonical(wire).encode())
        if b in N24:
            spec_quote(e.g,x,canonical(wire).encode())
            require3(x==getattr(native24.active,'binding',None),'NATIVE24_UNBOUND')
        raw=canonical(wire).encode();z=zlib.compress(raw,1)
        with e.g.tx() as d:
            check=one(d,'select meta,proof from px3_bind where k=?',k)
            if check:
                require3(check[0]==canonical(x) and self.build(k,None)==wire,'REPLAY_DRIFT')
            else:
                require3(not one(d,'select 1 from w2_op where j=?',k) and k not in e.q.nodes and quota(d,b,1),'EXISTING_OR_LIMIT')
                if b=='kimi__mem0_oss':
                    require3(x['sha'] not in self.old or eligible_wire201(b,x,d),'PRIOR_UNSAFE')
                    d.execute('insert into px201_op values(?,?)',(memidentity201(b,x),k))
                self.parent_state(d,x)
                if b in PG215:pg_slot215(d,x)
                if b in N24:
                    native24.tm25r.record(d,x,wire)
                    native24.claim(d,x,registration=True)
                if b in AC and tag[-1]==V21:
                    require3(any(a['root']==root and a['group']==b for a in AHEAD21)and tag[0]in ('evolution','reader'),'A_SCOPE')
                    old=key3(ns,tag[:2])
                    ok=one(d,"select req_sha from w2_op where j=? and b=? and state='SETTLED' and http=200 and hold=0 and estimated is not null",old,b)
                    require3(ok and ok[0]!=x['sha'] and ok[0]==self.nodes[old]['sha'] and not one(d,'select 1 from w2_op where req_sha=?',x['sha']),'A_UNCHANGED')
                    d.execute('insert into px21_fix values(?,?,?,?,?)',(k,old,b,x['sha'],ok[0]))
                elif qid:
                    hist=GRAPH3[root]['routes'][qid][3]
                    d.execute("insert into px3_target values(?,?,?,?,?)",(b,qid,ns,hist,k))
                d.execute("insert into px3_bind values(?,?,?,?)",(k,canonical(x),z,digest([x,hashbytes(z)])))
                d.execute("insert into px32_queue(k,b,p,role,parent,state) values(?,?,?,?,?,'READY')",(k,b,p,role,prev))
                d.execute("insert into px_launch values(?,?,?)",(k,ns,int(bool(qid))))
                self.z[k]=z;e.q.nodes[k]=self.nodes[k]=x
        return k
    def wait(self,e,k):
        while not e.stop() and not e.halt.is_set():
            with read211(e) as d:
                st=one(d,'select state from px32_queue where k=?',k)[0]
                if st=='DONE':
                    row=one(d,'select * from px32 where id=?',k)
                    require3(state3(row),'RECEIPT_DRIFT')
                    return row[5]
                if st=='READY' and virgin30(self.nodes[k]) and one(d,'select 1 from w2_op where req_sha=? and j<>?',self.nodes[k]['sha'],k):
                    if peer30(d,self.nodes[k]) is False:raise Block3('UNRESOLVED_OTHER_WIRE')
                require3(st in ('READY','SENT') and (st=='SENT' or quota(d,self.nodes[k]['group'],1)),st)
            if getattr(e,'mock_driver',None):e.mock_driver(k)
            else:time.sleep(.65)
        raise Block3('STOP')
    def snapshot(self,e,k,image=None):
        cached=self.profiles211.get(k)
        if cached is not None:
            require3(image is None or canonical(image)==cached,'PROFILE_CHANGED')
            return json.loads(cached)
        ns=self.nodes[k]['ns']
        with read211(e)as d:
            row=one(d,'select * from px32 where id=?',k)
            require3(state3(row),'NO_RECEIPT')
            proof=row[7]
            old=one(d,'select * from px3_snapshot where k=?',k)
        if old:
            require3(tuple(old[:3])==(k,ns,proof) and old[4]==digest(list(old[:4])),'SNAPSHOT_LINK')
            saved=json.loads(zlib.decompress(file3(self.dir/old[3],old[3])))
            require3(image is None or digest(image)==digest(saved),'NATIVE_REPLAY_DRIFT')
            if saved.get('v21'):
                with e.g.tx() as d:adverse21(d,self.nodes[k],saved)
            if self.nodes[k]['group'] in PROFILES:self.profiles211[k]=canonical(saved)
            return saved
        if image is None:return
        data=zlib.compress(canonical(image).encode(),1);h=hashbytes(data)
        self.dir.mkdir(mode=0o700,exist_ok=True)
        if not (self.dir/h).exists():
            with tempfile.NamedTemporaryFile(dir=self.dir,delete=False)as t:
                t.write(data);t.flush();os.fsync(t.fileno())
            os.replace(t.name,self.dir/h)
        file3(self.dir/h,h)
        record=[k,ns,proof,h]
        with e.g.tx()as d:
            d.execute("insert into px3_snapshot values(?,?,?,?,?)",(*record,digest(record)))
            adverse21(d,self.nodes[k],image)
        if self.nodes[k]['group'] in PROFILES:self.profiles211[k]=canonical(image)
        return image
    def inputs(self,b,root,q):
        p,m=oldgroup(b).split('__');h=GRAPH3[root];ns=namespace3(b,root)
        obj=self.c.questions[q];hist=list(self.c.contexts[obj.shared_context_id][:obj.end_index])
        route=h['routes'][q];parts=route3(h,root,q,False)
        require3(len(hist)==route[2] and digest(hist)==route[3]==self.c.meta[q]['visible_history_sha256'],'HISTORY')
        events=[hist[h['nodes'][k]['start']:h['nodes'][k]['end']] for k in parts]
        require3(all(digest(event)==h['nodes'][k]['batch_sha256'] for event,k in zip(events,parts)) and digest(self.c.events((p,m,q)))==digest(events),'ORDER')
        return dict(ns=ns,method=m,model=MODELS[p],query=obj.question+'\n\n'+obj.options_raw,events=events,history=hist),parts
    def reader(self,e,b,root,q,prev,sha,chunks):
        p,m=b.split('__')
        w,stats=self.c.reader((p,m,q),chunks,GRAPH3[root]['routes'][q][3])
        require3(max(stats['memory_section_tokens'],stats['memory_section_tokens_in_message'])<=1024,'MEMORY_SECTION')
        return self.enqueue(e,b,root,['reader',q],prev,sha,w,q)
    def mem(self,e,b,root,q,call):
        data,parts=self.inputs(b,root,q)
        ns=data['ns'];prev=digest([ns,'root']);image=dict(store=None,sha='',base=0,commits=0,facts=0)
        a=dict(ns='pmv1_'+ns[:40],panel='kimi' if b.startswith('deepseek__') else b.split('__')[0],query='',q=q)
        for i,part in enumerate(parts):
            tag=['observe',part];k=key3(ns,tag)
            if k in self.nodes:
                require3(self.nodes[k]['prev']==prev,'PREV')
                ready=self.snapshot(e,k) if self.finished(e,k) else None
                if ready:
                    require3(ready['prior']==image['sha'] and ready['count']==i+1,'MEM_PARENT')
                    prev=k;image=ready;continue
            v=dict(a,seq=i,step=i,base=image.get('base',i),n=i+1,events=data['events'][:i+1],commits=image.get('commits',i),store=image['store'],sha=image['sha'])
            x=call(v)
            wire=x['wire']
            require3(x['commits']==v['commits'] and (not i or x['sha']==image['sha']),'PREVIEW')
            msg=wire['input'][1]['content']
            require3(msg.count('## Existing Memories\n')==msg.count('\n\n## New Messages\n')==1,'LINKS')
            links=[r['id']for r in json.loads(msg.split('## Existing Memories\n',1)[1].split('\n\n## New Messages\n',1)[0])]
            require3(links==list(map(str,range(len(links)))),'LINK_ORDER')
            key=self.enqueue(e,b,root,tag,prev,x['sha'],wire)
            body=self.wait(e,key)
            y=call(dict(v,seq=i+1,store=image['store'] or x['store'],sha=x['sha'],text=body,req_sha=digest(wire),links=links,write_only=True))
            level=y['report']['level']
            require3(y['prior']==x['sha'] and y['seq']==i+1 and level in (0,1,2),'MEM_STATE')
            unchanged=level!=0
            with read211(e) as d:valid21(d,key)
            if unchanged:
                store=image['store'] or x['store']
                require3(y['commits']==v['commits'] and y['base']==v['base'] and y['sha']==x['sha'] and y['facts']==image['facts'] and y['report']['result']=='WRITE_FAILED_NO_CHANGE','MEM_SKIP')
                require3(hashbytes(zlib.decompress(base64.b64decode(store)))==x['sha'],'MEM_SKIP_PROOF')
                kind='NO_CHANGE'
            else:
                require3(y['commits']==v['commits']+1 and y['base']==i+1,'MEM_RECEIPT')
                store=y['store']
                kind='UPDATED' if y['facts']>image['facts'] else 'EMPTY'
            im=dict(count=i+1,prior=image['sha'],sha=y['sha'],store=store,facts=y['facts'],base=y['base'],commits=y['commits'],v21=kind,detail=dict(level=level,raw=digest(body)))
            image=self.snapshot(e,key,im)
            prev=key
        n=len(parts)
        result=call(dict(a,query=data['query'],seq=n,n=n,step=n,base=image.get('base',n),commits=image.get('commits',n),events=data['events'],store=image['store'],sha=image['sha']))
        require3(result['sha']==image['sha'],'ISOLATION')
        return self.reader(e,b,root,q,prev,image['sha'],result['chunks'])
    def finished(self,e,k):
        with read211(e) as d:return bool(one(d,"select 1 from px32_queue where k=? and state='DONE'",k))


    @contextmanager
    def child(self,b):
        method=oldgroup(b).split('__')[1];envs=ROOT3.parent/'personamem/envs'
        mem=method=='mem0_oss'
        actor=M3 if mem else ACT3
        file3(actor,'HASH_5a5c152036' if mem else 'HASH_5b6b854c39')
        if method=='amem':
            actor=B3/'am3.py'
            file3(actor,'HASH_862f71b2da')
        if b in AC:
            actor=LAB.parent/'v211_20261218/am211fields.py'
            file3(actor,'HASH_119b0967cf')
        if b=='kimi__simplemem':
            actor=V25.parent/'v29_work_20261222'/'actor_sm29.py'
            file3(actor,'HASH_64945ded99')
        runner=(B3.parent/'next17_1152/sm_offline' if method=='simplemem' else envs/method)/'bin/python'
        with tempfile.TemporaryDirectory(dir=B3,prefix='isolated-')as t:
            env=dict(PATH='/usr/bin:/bin',LANG='C.UTF-8',OMP_NUM_THREADS='1',MKL_NUM_THREADS='1',OPENBLAS_NUM_THREADS='1',RAYON_NUM_THREADS='1',TOKIO_WORKER_THREADS='1',PYTHONHASHSEED='0',TOKENIZERS_PARALLELISM='false',MEM0_TELEMETRY='False',ANONYMIZED_TELEMETRY='FALSE',HF_HUB_OFFLINE='1',TRANSFORMERS_OFFLINE='1',CUDA_VISIBLE_DEVICES='-1',HOME=t,TMPDIR=t)
            proc=subprocess.Popen([str(runner),'-B','-u',str(actor)],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,env=env,cwd=ROOT3 if mem else t)
            def call(v):
                proc.stdin.write(canonical(v).encode()+b'\n');proc.stdin.flush()
                import select
                require3(select.select([proc.stdout],[],[],180)[0],'NATIVE_TIMEOUT')
                raw=proc.stdout.readline()
                require3(raw,'NATIVE_EOF')
                x=json.loads(raw)
                if x.get('error'):raise Block3('CHILD_'+str(x['error'])[:36]+'_'+str(x.get('loc',[])[-1:])[:70])
                return x
            try:yield call
            finally:
                try:proc.stdin.close()
                except BrokenPipeError:pass
                proc.wait(timeout=60);proc.stdout.close()
    def stream3(self,e,b,root,q,call):
        data,parts=self.inputs(b,root,q);ns=data['ns'];prev=digest([ns,'root'])
        if b.startswith('deepseek__'):data['model']='deepseek-v4-pro'
        p,m=b.split('__');sm=m=='simplemem'
        windows=route3(GRAPH3[root],root,q,True)
        if b==SM23 and q in TERM24['questions']:
            end=TERM24['questions'][q]
            hist=data['history']
            require3(len(windows)==3 and len(hist)==116 and end==digest([P3,b,ns,windows[-1],'process_remaining',114,116,digest(hist[-2:])]),'BAD_TERMINAL')
            windows=windows+[end]
        idx=0;aux=0;last=0;pending=None;v=data;query=False
        if not sm:
            for n in range(len(parts),0,-1):
                k=key3(ns,['evolution' if n>1 else 'construction',parts[n-1]])
                if k not in self.nodes or not self.finished(e,k):continue
                image=self.snapshot(e,k)
                if image is None:continue
                require3(len(image['backend_state']['notes'])==n,'BAD_RESTORE')
                prev=k;last=n;data.update(restored=n,image=image)
                break
        for i in range(1,2*len(parts)+len(windows)+64):
            x=call(v);op=x['op']
            require3(x['seq']==i,'ACTOR_SEQUENCE')
            state=digest(x['store'])
            if b==SM30:require3(x.get('attempt',0)==0,'SM_NATIVE_RETRY_HELD')
            if pending is not None:
                if b in AC:
                    logs=x['logs'];require3(len(logs)==(1 if last==1 else 2),'FALLBACK_LEDGER')
                    with e.g.tx() as d:
                        a=canonical(logs);sig=digest([pending,a,state])
                        d.execute('insert or ignore into px201_native values(?,?,?)',(pending,a,sig))
                        require3(tuple(one(d,'select log,proof from px201_native where k=?',pending))==(a,sig),'FALLBACK_DRIFT')
                if pending in SM_ALL24:require3(digest(x['store'])==SM_ALL24[pending]['state'],'SM23_COLD')
                self.snapshot(e,pending,x['store'])
                pending=None
            if op=='reader':
                require3((sm and idx==len(windows) and aux>=1) or (not sm and last==len(parts) and len(x['store']['backend_state']['notes'])==last),'MISSING_STEP')
                return self.reader(e,b,root,q,prev,state,x['chunks'])
            if sm:
                allowed={'_generate_memory_entries':.1,'_generate_memory_entries_from_window':.1,'_analyze_information_requirements':.2,'_generate_targeted_queries':.3,'_analyze_query':.1,'_analyze_information_completeness':.1,'_generate_missing_info_queries':.3}
                require3(op in allowed and x['temp']==allowed[op],'SM_OPERATION')
                cap=4096
                if op.startswith('_generate_memory_entries'):
                    require3(not query and idx<len(windows),'EXTRA_GENERATION')
                    tag=['window',windows[idx]];idx+=1
                else:
                    require3(idx==len(windows),'EARLY_AUX')
                    query=True;aux+=1;tag=['search',q,aux]
            else:
                kind=op.split('/')[-2];cap={'construction':1024,'evolution':4096}[kind]
                if kind=='construction':last+=1
                require3(x['cap']==cap and x['turn']==last and 0<last<=len(parts),'AMEM_SEQUENCE')
                tag=[kind,parts[last-1]]
            wire=self.c.wire((p,m,q),dict(messages=x['messages'],max_tokens=cap))
            wire['temperature']=x['temp']
            if sm and tag[0]=='window' and tag[1] in TERM24['stages']:
                proof=TERM24['stages'][tag[1]]
                require3(b==SM23 and (digest(wire),state,prev)==(proof['wire'],proof['store'],proof['prior']),'TAIL_DRIFT')
            if not sm:wire['text']={'format':{'type':'json_object'}}
            k=self.enqueue(e,b,root,tag,prev,state,wire,method_op=op)
            if getattr(e,'mock_driver',None):e.mock_node=x
            v=dict(seq=i,text=self.wait(e,k))
            prev=k
            if not query and (sm or kind=='evolution' or last==1):pending=k
        raise Block3('AUX_REVIEW')
    def profile201(self,e,b,root,q):
        p,m=b.split('__');h=GRAPH3[root];ns=namespace3(b,root)
        o=Proposed((p,m,q),self.c);o.ns=ns;o.last=digest([ns,0])
        prev=digest([ns,'root']);route=route3(h,root,q,False)
        require3(len(route)==len(o.events) and h['routes'][q][3]==self.c.meta[q]['visible_history_sha256'],'PROFILE_CUTOFF')
        for index,node in enumerate(route,1):
            require3(digest(o.events[index-1])==h['nodes'][node]['batch_sha256'],'PROFILE_BATCH')
            tag=['update',node];key=key3(ns,tag)
            if key in self.nodes and (key in self.profiles211 or self.finished(e,key)):
                snap=self.snapshot(e,key)
                if snap:
                    require3(snap['prior']==o.last and self.nodes[key]['prev']==prev,'PROFILE_PARENT')
                    o.update(index,snap['text']);require3(o.last==snap['after'],'PROFILE_IMAGE')
                    prev=key;continue
            prior=o.last
            k=self.enqueue(e,b,root,tag,prev,prior,json.loads(o.wire()))
            raw=self.wait(e,k)
            with read211(e)as d:valid21(d,k)
            text1,kind,detail=update21(o,index,raw)
            self.snapshot(e,k,dict(prior=prior,text=text1,after=o.last,v21=kind,detail=detail))
            prev=k
        docs=[]
        if m=='profile_hybrid':
            rank=self.ranks[p,q];obs=[text(ev) for ev in o.events]
            docs=[obs[j][lo:hi]for j,lo,hi in rank['spans']]
            require3(digest(docs)==rank['rank_sha'] and rank['history']==h['routes'][q][3],'PROFILE_RETRIEVAL')
        body,_=o.pack(docs)
        require3(self.c.tok.count(serialize(body))<=1024,'PROFILE_BUDGET')
        return self.reader(e,b,root,q,prev,o.last,[body])
    def issue3(self,e,b,root,q,exc):
        if e.halt.is_set() or e.stop():return
        where=traceback.extract_tb(exc.__traceback__)[-1]
        reason=str(exc)[:128] if isinstance(exc,Block3) else type(exc).__name__
        with e.g.tx()as d:
            d.execute('insert or ignore into px21_hold values(?,?,?,?,?,?)',(b,namespace3(b,root),q,reason,where.lineno,time.time()))
            if b==SM23 and not getattr(e,'mock_driver',None):
                d.execute('insert or ignore into px24_failed values(?,?,?,?,?)',(b,namespace3(b,root),q,reason,time.time()))
            if b in PG215 and namespace3(b,root) in PG217:
                d.execute('insert into px32_event values(?,?,?,?)',(time.time(),PG217[namespace3(b,root)][4],b.split('__')[0],'PG217_STOP_'+reason))
        print('THIRD_ISOLATED',b,q,reason,where.lineno,flush=True)
    def active3(self,e,b,root):
        ns=namespace3(b,root);h=GRAPH3[root]
        with read211(e)as d:
            done={r[0]for r in d.execute('select q from px3_target where b=? and ns=? union select q from px21_live where b=? and ns=?',(b,ns,b,ns))}
            if b==SM23 and not getattr(e,'mock_driver',None):done=set(h['routes'])-allowed23(d,root)
        todo=sorted(set(h['routes'])-done,key=lambda q:(h['routes'][q][2],q))
        if b in AC:todo.sort(key=lambda j:j not in REWORK[b])
        for q in todo:
            if e.stop() or e.halt.is_set():return
            if b in AC and q in DENY201[b]:continue
            if self.dependency4(e,b,root,q):continue
            first=route3(h,root,q,b.endswith('simplemem'))[0]
            if (b,root,first) in self.blocked:
                with e.g.tx()as d:d.execute('insert or ignore into px21_hold values(?,?,?,?,?,?)',(b,ns,q,'PROTECTED_PILOT_NODE',0,time.time()))
                continue
            if e.halt.is_set() or e.stop():return
            if shutil.disk_usage(B3).free<12*2**30:return
            with read211(e)as d:
                if not quota(d,b,1) or (limited(d,b,time.time()) if b in (GB,AM30,SM30,'kimi__amem201') else one(d,'select 1 from px194_review where b=? and until_at>4000000000',b)):return
            try:
                if b in PROFILES:
                    self.profile201(e,b,root,q)
                    continue
                with self.child(b)as call:
                    if b.endswith('__mem0_oss'):self.mem(e,b,root,q,call)
                    else:self.stream3(e,b,root,q,call)
            except Exception as err:
                if isinstance(err,Block3) and str(err) in ('STOP','EXISTING_OR_LIMIT'):return
                self.issue3(e,b,root,q,err)
                if b in FRESH30:return
    def dependency4(self,e,b,root,q):
        # A failure can only block a descendant of that exact immutable node.
        ns=namespace3(b,root)
        path=route3(GRAPH3[root],root,q,b.endswith('simplemem'))
        with e.g.tx()as d:
            for k,why,meta in d.execute("""select v.k,v.state,x.meta from px32_queue v join px3_bind x using(k)
              where v.b=? and v.role='writer' and v.state in ('UNKNOWN','QUARANTINED','BLOCKED')""",(b,)):
                x=json.loads(meta)
                if x['ns']!=ns:continue
                op,node=x['tag'][:2]
                if not (node==q if op=='search' else node in path):continue
                d.execute("insert or ignore into px21_hold values(?,?,?,?,?,?)",(b,ns,q,why,0,time.time()))
                return True
        return False
    def roots4(self,e,b):
        # Always resume an existing frontier before opening a new one.
        with read211(e)as d:
            pending={json.loads(x[0])['root']for x in d.execute("select meta from px3_bind join px32_queue using(k) where b=? and state='READY'",(b,))}
            done={i[0]for i in d.execute('select q from px3_target where b=? union select q from px21_live where b=?',(b,b))}
            if b==SM23 and not getattr(e,'mock_driver',None):
                return sorted({spec['root'] for spec in SM_ALL24.values() if allowed23(d,spec['root'])})
        return sorted((r for r,h in GRAPH3.items() if set(h['routes'])-done),key=lambda r:(r not in pending,b in AC and not set(GRAPH3[r]['routes']).intersection(REWORK[b]),min(a[2] for a in GRAPH3[r]['routes'].values()),r))
    def launch(self,e):
        from queue import SimpleQueue,Empty
        self.pending4={}
        if not getattr(e,'mock_driver',None):
            threading.Thread(target=native24.schedule25,args=(sys.modules[__name__],self,e),daemon=True).start()
        if not getattr(e,'mock_driver',None):
            for group215 in PG215:threading.Thread(target=pg_start215,args=(self,e,group215),daemon=True).start()
            for model21 in ('deepseek','kimi'):
                for slot in range(3):
                    threading.Thread(target=runfix21,args=(self,e,model21,slot),daemon=True).start()
        def loop(b,tasks):
            while not e.stop() and not e.halt.is_set():
                try:r=tasks.get_nowait()
                except Empty:return
                if b in FRESH30 and r!=FRESH30[b][0]:
                    while not e.stop() and not e.halt.is_set():
                        with read211(e)as d:
                            if limited(d,b,time.time()):return
                            if sealed30(d,b):break
                            if one(d,'select 1 from px21_hold where b=? and ns=?',b,namespace3(b,FRESH30[b][0])):return
                        time.sleep(2)
                if b==GB and r!=GROOTS[0]:
                    while not e.stop() and not e.halt.is_set():
                        with read211(e) as d:
                            if limited(d,b,time.time()):return
                            if native211(d):break
                        time.sleep(2)
                try:self.active3(e,b,r)
                except Exception as exc:
                    print('THIRD_HOLD',b,type(exc).__name__,flush=True)
                    return
        def supply():
            todo=[]
            for b in THIRD:
                if b in N24 or b in PG215 or b in LEGACY or (b in AC and b not in (GB,AM30,'kimi__amem201')) or b in ('deepseek__profile','deepseek__profile_hybrid'):continue
                tasks=SimpleQueue()
                roots=self.roots4(e,b)
                if b==SM30:continue
                if b in FRESH30:roots=[r for r in FRESH30[b] if r in roots]
                if b==GB:roots=[r for r in GROOTS if r in roots]
                for r in roots:tasks.put(r)
                self.pending4[b]=tasks
                p,m=b.split('__')
                for i in range(min(tasks.qsize(),LANES4[p][m])):todo.append((i,p,b,tasks))
            for i,p,b,tasks in sorted(todo,key=lambda row:(row[0],row[1]=='deepseek')):
                if p=='deepseek':continue
                if e.stop() or e.halt.is_set():return
                if not tasks.empty():
                    threading.Thread(target=loop,args=(b,tasks),daemon=True).start()
                    if not getattr(e,'mock_driver',None):time.sleep(.95)
            while not e.stop() and not e.halt.is_set():
                with read211(e)as d:busy=primary4(d)
                if not busy:break
                if getattr(e,'mock_driver',None):return
                time.sleep(10)
            for i,p,b,tasks in todo:
                if p!='deepseek':continue
                if e.stop() or e.halt.is_set():return
                if not tasks.empty():
                    threading.Thread(target=loop,args=(b,tasks),daemon=True).start()
                    if not getattr(e,'mock_driver',None):time.sleep(1)
        threading.Thread(target=supply,daemon=True).start()

def primary4(d):
    return one(d,"select 1 from px32_queue where p='deepseek' and state in ('READY','SENT','RETRY_WAIT') and b in ("+','.join('?'*len(SECOND))+") limit 1",*SECOND)

def spec195():
    return dict(protocol='V19.5',pack=BATCH_PIN,groups=SECOND,normal=NORMAL,infra_only=RETRY,
                nanousd=None,aggregate_usd=None,cumulative_usd=None,legacy_scope_pins=LIMITS,
                amendment=AMENDMENT,limit=14511,gpt_delta=EXTEND,limits_by_calls={m:v[0] for m,v in LIMITS.items()},
                dispatch_limits=dict(deepseek=14,kimi=7,gpt=14,shared=28,**{"global":28}),resend_unknown=False,wallet_buffer_usd=5,
                reuse_answers=False,split='v1-32k',paid=True)

def check195(home,data):
    must(__debug__,'OPTIMIZED')
    path=home/'prefix32_v195.ACTIVE.json'
    must(path.is_file() and not path.is_symlink() and not path.stat().st_mode & 0o077,'GRANT195')
    raw=path.read_bytes()
    must(hashbytes(raw)==data['prefix195_sha'] and raw==canonical(spec195()).encode(),'CAP195')
    return hashbytes(raw)

class Review:
    def __init__(self,c,packed,pin):
        assert hashbytes(packed)==pin
        self.c=c;self.ops={};self.groups={};self.namespaces=set()
        package=json.loads(zlib.decompress(packed))
        assert package['enabled'] is False and package['phase']==phase
        active=set(FIRST)
        planned={p+'__'+m for p in ('deepseek','kimi','gpt') for m in ('no_memory','recent_window','full_history','naive_rag','hybrid_rag','rf_mem','rolling_summary','rolling_summary_plus_hybrid_rag')}
        assert set(package['ops'])==planned-active and len(active)==6 and active<=planned
        for b,ops in package['ops'].items():
            p,m=b.split('__');qs=set();cuts=set();roots=set();parents=set();writers=set()
            for x in ops:
                ns=x['ns'];k=x['op'];prev=x['prev'];root=digest([ns,'root'])
                assert k not in self.ops and x['enabled'] is False and (p,m,b)==(x['model'],x['method'],x['group'])
                assert ns==digest([phase,'32k',p,m,x['persona'],x['ctx']])
                roots.add(ns)
                if prev!=root:
                    parent=self.ops[prev]
                    assert m==pl.RS and parent['role']=='writer' and parent['ns']==ns and parent['end']==x.get('start',x['end'])
                    parents.add(prev)
                h=c.contexts[x['ctx']]
                if x['role']=='writer':
                    assert m==pl.RS and x['save']==1024 and x['limit']==4096 and 0<=x['start']<x['end']<=len(h)
                    assert x['step']==(1 if prev==root else parent['step']+1) and (prev!=root or x['start']==0)
                    assert digest(h[x['start']:x['end']])==x['batch_sha']
                    assert k==digest([ns,'writer',prev,x['start'],x['end'],x['batch_sha']])
                    writers.add(k)
                else:
                    q=x['q'];item=c.questions[q]
                    assert x['role']=='reader' and q not in qs and x['limit']==256 and x['memory']==(None if m=='full_history' else 1024)
                    assert (prev!=root)==(m==pl.RS) and x['end']==len(h[:item.end_index])
                    assert str(item.persona_id)==str(x['persona']) and item.shared_context_id==x['ctx'] and digest(item.public())==x['public_sha']
                    assert x['history']==c.meta[q]['visible_history_sha256'] and k==digest([ns,'reader',q,prev,x['history'],x['public_sha']])
                    qs.add(q);cuts.add((ns,x['end']))
                self.ops[k]=x
            assert qs==set(c.questions) and (len(roots),len(cuts))==(37,222) and writers==parents
            assert not self.namespaces & roots
            self.namespaces.update(roots)
            self.groups[b]=ops
        assert len(self.ops)==14226 and len(self.namespaces)==666
    def production_candidates(self):return ()
    def render(self,k,previous):
        x=self.ops[k];p=x['model'];m=x['method'];c=self.c;role=x['role']
        assert x['enabled'] is False
        if m==pl.RS:
            adapter=SimpleNamespace(c=c,nodes=self.ops,readers={k:{}})
            return pl.Plans.build(adapter,k,previous)
        assert not previous and role=='reader'
        key=(p,m,x['q'])
        if m==pl.RF:
            ts=pl.turns(c.contexts[x['ctx']][:x['end']]);ids=x['ids']
            assert digest(ids)==x['rank_sha'] and len(set(ids))==len(ids) and all(0<=i<len(ts) for i in ids)
            docs=[ts[i] for i in ids]
        elif m in ('naive_rag','hybrid_rag'):
            obs=[text(ev) for ev in c.events(key)];docs=[]
            for i,a,b in x['spans']:
                assert 0<=i<len(obs) and 0<=a<b<=len(obs[i])
                docs.append(obs[i][a:b])
            assert digest(docs)==x['rank_sha']
        else:
            docs=[] if m=='no_memory' else [text(ev) for ev in c.events(key)]
            if m=='recent_window':docs.reverse()
        wire,t=c.reader(key,docs,x['history'])
        if m!='full_history':assert max(t['memory_section_tokens'],t['memory_section_tokens_in_message'])<=1024
        if p=='deepseek':wire=pl.w.v12.ds.wire_for(wire['input'],role)
        assert wire.get('max_tokens',wire.get('max_output_tokens'))==256 and wire['stream'] is False
        return wire

class Second(ld.Queue,Review):
    def __init__(self,c,pack):
        Review.__init__(self,c,pack,BATCH_PIN)
        self.phase=digest(['19.5',BATCH_PIN])
        self.nodes=self.ops;self.readers={};self.children={};self.entry=[]
        for k,x in self.nodes.items():
            if x['prev']==digest([x['ns'],'root']):self.entry.append(k)
            else:self.children.setdefault(x['prev'],[]).append(k)
    def build(self,k,prior):
        x=self.nodes[k]
        if x['method']!=RS:
            must(not prior and x['role']=='reader' and x['prev']==digest([x['ns'],'root']),'ROOT195')
            path=self.snapshot_dir/(k+'.z')
            if path.is_file() and not path.is_symlink():
                raw=zlib.decompress(path.read_bytes())
                must(hashbytes(raw)==x['dry_sha'],'READER_SNAPSHOT195')
                wire=json.loads(raw)
                must(digest(wire)==x['dry_sha'],'READER_CANONICAL195')
                return wire
        result=self.render(k,prior)
        if x['method']!=RS or not prior:must(digest(result)==x['dry_sha'],'WIRE195')
        return result

def fresh211(x):
    return (x['group']==GB and x.get('root') in GROOTS and x.get('ns')==namespace3(GB,x['root']) and
            x['op']==key3(x['ns'],x['tag']) and x['op'] not in CORRECTIONS and len(x['tag'])==2 and
            x['tag'][0] in ('construction','evolution','reader'))

def native211(d):
    return one(d,"""select 1 from px201_native a join px3_snapshot s using(k) join px32_queue v using(k)
           join px3_bind y using(k) where v.b=? and v.state='DONE' and json_extract(y.meta,'$.root')=?
           and json_extract(y.meta,'$.tag[0]')='evolution' and length(a.proof)=64 and length(s.proof)=64 limit 1""",GB,GROOTS[0])

def first211(d,x):
    if not fresh211(x):return False
    # The only admissible text collision is a distinct, verified V19 node in this virgin scope.
    # Pilot/legacy payloads have already been checked at binding and cold startup.
    for j,b,state,code,hold,meta in d.execute("""select o.j,o.b,o.state,o.http,o.hold,t.meta from w2_op o
            left join px3_bind t on o.j=t.k where o.b in ('gpt__amem','gpt__amem201') and o.req_sha=?""",(x['sha'],)):
        if j==x['op'] or b!=GB or state!='SETTLED' or code!=200 or hold or not meta:return False
        prior=json.loads(meta)
        if not fresh211(prior) or prior['op']!=j or prior['sha']!=x['sha'] or prior['tag'][0]!=x['tag'][0]:return False
        if (prior['ns'],prior['tag'])==(x['ns'],x['tag']):return False
        if prior['role']!='writer' or x['role']!='writer':return False
        if prior['tag'][1] not in GRAPH3[prior['root']]['nodes'] or x['tag'][1] not in GRAPH3[x['root']]['nodes']:return False
    if native211(d):return True
    if x['root']!=GROOTS[0] or x['role']!='writer':return False
    return not one(d,"select 1 from w2_op where b=? and j<>? and (state<>'SETTLED' or http<>200 or estimated is null or hold<>0)",GB,OLD400[0])

@contextmanager
def read211(e):
    if getattr(e,'grant','mock195')=='mock195':
        with e.g.tx() as d:yield d
        return
    with closing(e.g.connect()) as d:
        d.execute('pragma query_only=on')
        d.execute('begin')
        yield d

def amended21(self,e,head):
    b=head['group'];root=head['root'];p=b.split('__')[0];h=GRAPH3[root];ns=namespace3(b,root)
    require3(b in ('deepseek__amem201','kimi__amem201'),'PANEL')
    def key(t,n):return key3(ns,[t,n])
    def eligible(k):
        with read211(e)as d:
            return bool(one(d,"select 1 from w2_op where j=? and b=? and state='SETTLED' and http=200 and estimated is not null and hold=0",k,b))
    def api(v,t):
        require3(v['cap']==(1024 if t=='construction'else 4096) and v['temp']==0 and v['op'].split('/')[-2]==t,'A_CONFIG')
        payload=self.c.wire((p,'amem',qid),dict(messages=v['messages'],max_tokens=v['cap']))
        payload['temperature']=v['temp'];payload['text']={'format':FORMATS[t]}
        actual=json.loads(canonical(payload))
        if p=='deepseek':
            actual=w.ds16(v['messages'],0);actual.update(max_tokens=v['cap'],response_format=FORMATS[t])
        else:actual['text']={'format':dict(type='json_schema',**FORMATS[t]['json_schema'])}
        return payload,digest(actual)
    def archive(n,k,state,source,logs):
        raw=zlib.compress(canonical(state).encode(),1);sig=hashbytes(raw)
        if not (self.dir/sig).exists():
            with tempfile.NamedTemporaryFile(dir=self.dir,delete=False)as h1:
                h1.write(raw);h1.flush();os.fsync(h1.fileno())
            os.replace(h1.name,self.dir/sig)
        file3(self.dir/sig,sig)
        with e.g.tx()as d:
            receipt=one(d,'select proof from px32 where id=?',k)[0]
            detail=canonical([source,logs,receipt])
            rec=[b,root,n,k,sig,detail]
            d.execute("insert into px21_amstate values(?,?,?,?,?,?,?)",(*rec,digest(rec)))
    def prior(n):
        with read211(e)as d:a=one(d,"select * from px21_amstate where b=? and root=? and node=?",b,root,n)
        if not a:return None
        require3(a[-1]==digest(list(a[:-1])) and eligible(a[3]),'A_PROOF')
        return a[3],json.loads(zlib.decompress(file3(self.dir/a[4],a[4])))
    # Never cross protocol or deliberately re-use an answer from a different question.
    paths=[]
    for qi in h['routes']:
        if qi in DENY201[b]:continue
        nodes=route3(h,root,qi,False)
        if len(nodes)>1 and nodes[1]==head['target']:paths.append((nodes,qi))
    done=set()
    for nodes,qid in sorted(paths,key=lambda v:(-len(v[0]),v[1])):
        if e.stop() or e.halt.is_set():return
        with read211(e) as d:
            saved=one(d,'select k,old,req from px21_answer where b=? and q=?',b,qid)
            if saved:
                require3(saved[1]==key('reader',qid) and saved[0]in (saved[1],key3(ns,['reader',qid,V21])) and
                      self.nodes[saved[0]]['sha']==saved[2] and one(d,"select 1 from w2_op o join w2_answer a using(j) where j=? and o.req_sha=? and o.http=200 and o.state='SETTLED'",saved[0],saved[2]),'READER_PROOF')
                continue
        seq=[]
        for j,n in enumerate(nodes):
            if not eligible(key('construction',n)) or (j and not eligible(key('evolution',n))):break
            seq.append(n)
        rd=key('reader',qid)
        full=len(seq)==len(nodes) and eligible(rd)
        if len(seq)<2 or (not full and seq[-1] in done):continue
        data,parts=self.inputs(b,root,qid)
        if p=='deepseek':data['model']='deepseek-v4-pro'
        data['events']=data['events'][:len(seq)]
        restored=0;parent=None
        for idx in range(len(seq)-1,-1,-1):
            z=prior(seq[idx])
            if z:
                parent,im=z;restored=idx+1;data.update(restored=restored,image=im);break
        with self.child(b)as call:
            v=call(data)
            if restored:require3(digest(v['store'])==digest(im),'A_COLD')
            for j in range(restored,len(seq)):
                n=seq[j];src=key('construction',n)
                require3(v['turn']==j+1 and api(v,'construction')[1]==self.nodes[src]['sha'],'CONSTRUCTION_DRIFT')
                v=call(dict(seq=v['seq'],text=self.wait(e,src)))
                if j:
                    payload,req=api(v,'evolution');old=key('evolution',n)
                    if j==1:require3(req==head['candidate_sha'] and old==head['op'] and self.nodes[old]['sha']==head['request'],'A_HEAD_DRIFT')
                    if req==self.nodes[old]['sha']:parent=old
                    else:
                        newtag=['evolution',n,V21]
                        k=key3(ns,newtag)
                        if k not in self.nodes:
                            parent=self.enqueue(e,b,root,newtag,parent,digest([v['store'],src,self.nodes[src]['sha']]),payload,method_op=v['op'])
                        else:
                            require3(self.nodes[k]['sha']==req and self.nodes[k]['prev']==parent,'FIX_DRIFT');parent=k
                    v=call(dict(seq=v['seq'],text=self.wait(e,parent)))
                else:parent=src
                require3(v['store']['max_observation_index']==j+1 and len(v['logs'])==(2 if j else 1),'A_NATIVE')
                archive(n,parent,v['store'],src,v['logs'])
                done.add(n)
            require3(v['op']=='reader','A_END')
            if not full:continue
            chunks=v['chunks'];im=v['store']
        # Original branch and an independent cold read must agree before paying for a changed Reader.
        with self.child(b) as cold:
            vv=cold(dict(data,restored=len(nodes),image=im))
            require3(vv['op']=='reader'and digest(vv['store'])==digest(im) and digest(vv['chunks'])==digest(chunks),'A_RETRIEVE')
        reader,st=self.c.reader((p,'amem201',qid),chunks,h['routes'][qid][3])
        require3(max(st['memory_section_tokens'],st['memory_section_tokens_in_message'])<=1024,'A_CAP')
        req=digest(w.v12.ds.wire_for(reader['input'],'reader') if p=='deepseek'else reader)
        if req==self.nodes[rd]['sha']:new=rd
        else:
            new=self.enqueue(e,b,root,['reader',qid,V21],parent,digest(im),reader,qid)
            self.wait(e,new)
        with e.g.tx()as d:
            d.execute('insert or ignore into px21_answer values(?,?,?,?,?)',(b,qid,new,rd,req))
            require3(tuple(one(d,'select k,old,req from px21_answer where b=? and q=?',b,qid))==(new,rd,req),'A_ANSWER')

def runfix21(self,e,p,slot=0):
    for head in [a for a in AHEAD21 if a['group'].split('__')[0]==p][slot::3]:
        with read211(e) as d:
            if one(d,'select 1 from px21_amhold where b=? and root=?',head['group'],head['root']):continue
        if e.stop()or e.halt.is_set():return
        if head['group'].split('__')[0]!=p:continue
        try:amended21(self,e,head)
        except Exception as er:
            if e.stop()or e.halt.is_set():return
            code=str(er)[:96]if isinstance(er,Block3)else type(er).__name__
            print('AM21_HELD',p,head['root'][:10],code,flush=True)
            with e.g.tx()as d:d.execute('insert or ignore into px21_amhold values(?,?,?,?)',(head['group'],head['root'],code,time.time()))

def wrap21(queue):
    # Parent is immutable. Preserve the failure as a link, never write truncated output into px32.
    original=queue.parent_state
    def parent(d,x):
        k=x['prev']
        if 'rolling_summary' not in x['group'] or k==digest([x['ns'],'root']):return original(d,x)
        skip=one(d,'select b,parent,proof from px21_rs where k=?',k)
        if not skip:return original(d,x)
        prev=queue.nodes[k]
        must((x['group'],x['ns'],'writer',skip[1])==(prev['group'],prev['ns'],prev['role'],prev['prev']) and skip[0]==prev['group'],'SKIP_LINK')
        summary,proof=parent(d,prev)
        return summary,digest([V21,k,proof,skip[2]])
    queue.parent_state=parent

def roll21(d,q):
    for k,b,p,req,resp,raw,wire,amt,oid in list(d.execute("""select v.k,v.b,v.parent,o.req_sha,o.response_sha,o.raw,o.wire,o.estimated,o.id
      from px32_queue v join w2_op o on o.j=v.k join px_choice c on c.k=v.k and c.oid=o.id
      where v.b like '%__rolling_summary%' and v.state='QUARANTINED' and v.role='writer'
      and o.state='QUARANTINED' and o.reason in ('FINISH','WRITER_LENGTH','INCOMPLETE','INCOMPLETE_TEXT')
      and o.http=200 and o.hold=0 and o.estimated is not null and not exists (select 1 from px21_rs where k=v.k)""")):
        # A confirmed terminal response is required even when there is a billing receipt.
        w1=zlib.decompress(wire);r1=zlib.decompress(raw)
        must(hashbytes(w1)==req and hashbytes(r1)==resp,'RS_HASH')
        r=json.loads(r1);a=json.loads(w1);x=q.nodes[k]
        if r.get('error') or not r.get('usage') or not r.get('id') or r.get('model')not in {a['model'],*({'deepseek-v4-pro-0813'} if x['model']=='deepseek' else set())}:continue
        if x['model']=='deepseek':
            ch=r.get('choices')or []
            if len(ch)!=1 or ch[0].get('finish_reason')!='length' or r['usage'].get('completion_tokens')!=a['max_tokens']:continue
        elif r.get('status')!='incomplete' or (r.get('incomplete_details')or {}).get('reason')!='max_output_tokens' or r['usage'].get('output_tokens')!=a['max_output_tokens']:continue
        if one(d,"select 1 from w2_op where j=? and id<>? and (state in ('SENT','RECEIVED','UNKNOWN','SETTLED') or http=200)",k,oid):continue
        if one(d,'select 1 from px32 where id=?',k):continue
        part=q.part(k)
        built,pre=part.prepare(d,k)
        must(digest(built)==req and one(d,'select pre from w2_op where id=?',oid)[0]==pre,'RS_BIND')
        d.execute("insert into px21_rs values(?,?,?,?)",(k,b,p,digest([V21,k,p,req,resp,oid,amt])))
        d.execute("update px32_queue set state='READY' where parent=? and state='WAIT'",(k,))
        for (qid,) in d.execute("""with recursive links(k,role) as (select k,role from px32_queue where parent=? union all select t.k,t.role from px32_queue t join links l on t.parent=l.k) select k from links where role='reader'""",(k,)):
            d.execute('insert or ignore into px21_impact values(?,?,?)',(b,q.nodes[qid]['q'],k))

class Both:
    def __init__(self,first,home):
        pack=home/'checks/prefix32_v194/batch18.pack'
        must(not pack.is_symlink() and __debug__,'PACK195')
        second=Second(first.c,pack.read_bytes())
        second.snapshot_dir=home/'checks/prefix32_v195/immutable'
        self.a=first;self.b=second;wrap21(first);wrap21(second);self.c=first.c;self.phase=first.phase
        must(not second.namespaces.intersection(x['ns'] for x in first.nodes.values()),'SHARED_DOMAIN')
        self.nodes={**first.nodes,**second.nodes}
        self.children={**first.children,**second.children}
        self.entry=[*first.entry,*second.entry]
        must(len(self.nodes)==35880 and len(SECOND)==18 and sum(SECOND.values())==14226,'SIZE195')
        for p in NORMAL:must(sum(n for b,n in SECOND.items() if b.startswith(p+'__'))==NORMAL[p],'CALLS195')
        self.third=Third(first.c)
        self.third.ranks={(x['model'],x['q']):x for x in second.nodes.values() if x['method']=='hybrid_rag'}
        must(len(self.third.ranks)==1767,'RANKS')
    def part(self,k):return self.third if k in self.third.nodes else self.b if k in self.b.nodes else self.a
    def prepare(self,d,k):return self.part(k).prepare(d,k)
    def parent_state(self,d,x):return self.part(x['op']).parent_state(d,x)
    def build(self,k,previous):return self.part(k).build(k,previous)
    def checkpoint(self,d,key,oid):return self.part(key).checkpoint(d,key,oid)

def one(d,sql,*args):return d.execute(sql,args).fetchone()

def spec_quote(g,x,raw):
    if x['group']==off28.DS and x['ns'] in off28.ALLOWED:
        native214(g,x,raw)
        return off28.newquote(x,raw)
    if x['group'] in NATIVE214:return native214(g,x,raw)
    b={'kimi':'fk','deepseek':'fd','gpt':'gh'}[x['model']]
    if x['group'] in THIRD and b=='gh' and x['limit']==1024:
        raw=canonical(dict(json.loads(raw),max_output_tokens=4096)).encode() # price envelope only
    return w.quote(g,b,x['role'],raw)

def output_failure(d,x,a,v,why,engine):
    # Only a trusted, bound and priced model receipt can enter this path.
    p=x['model'];role=x['role'];limit=x['limit']
    if why not in ('OBSERVED_CHANNEL_reported_output_above_cap','READER_OUTPUT_OVER_LIMIT',
            'WRITER_LENGTH','INVALID_ANSWER','INCOMPLETE_READER','INCOMPLETE_TEXT',
            'INCOMPLETE_MESSAGE','FINISH','RH_VISIBLE','EMPTY_USAGE','EMPTY','INCOMPLETE'):
        return
    if v.get('error') or v.get('status') not in (None,'completed','incomplete'):return
    finishes=[v.get('finish_reason')]
    details=v.get('incomplete_details') or {}
    if not isinstance(details,dict) or (details and details.get('reason') not in ('length','max_output_tokens')):return
    finishes.append(details.get('reason'))
    if p=='deepseek':
        if len(v['choices'])!=1:return
        ch=v['choices'][0];msg=ch['message'];finishes.append(ch['finish_reason'])
        if msg.get('role')!='assistant' or any(msg.get(k) for k in ('tool_calls','function_call','refusal')):return
        if any(part.get(k) for part in (v,ch,msg) for k in ('reasoning_details','thinking_content','tool_calls','function_call')):return
        if any(part.get('reasoning_content') for part in (v,ch)) or any(part.get(k) for part in (ch,msg) for k in ('reasoning','thinking')):return
        if msg.get('reasoning_content') is not None and not isinstance(msg['reasoning_content'],str):return
        text=msg['content']
        route=w.visible.strict.channel_fault(w.chat.request([],w.v12.ds.CAP[role] if x['group'] in PG215 else limit),dict(v,model=w.v12.ds.MODEL),role,
            allow_explicit_evidence=True,check_output_cap=False)
        if route:return
        u=v['usage'];detail=u.get('completion_tokens_details')
        if detail is not None and not isinstance(detail,dict):return
        counts=[obj['reasoning_tokens']for obj in (detail or {},u,v) if obj.get('reasoning_tokens') is not None]
        if any(type(n)!=int or not 0<=n<=u['completion_tokens'] or n!=counts[0] for n in counts):return
        if ch['finish_reason'] not in ('stop','length','max_output_tokens'):return
        if (x['group'] in PG215 and ch['finish_reason']=='length' and text in ('',None)
                and counts and counts[0]==u['completion_tokens']>0 and v.get('model')in w.v12.ds.RETURN_IDS):
            sent=engine.q.third.build(x['op'],None)
            if (valid_pg215(p,sent,x['tag']) if role=='writer' else sent==w.v12.ds.wire_for(sent['messages'],'reader')):return 'TRUNCATED'
    else:
        if p=='gpt':
            expected=w.core.writer_instructions.FULL if role=='writer' else w.core.INS
            ins=v.get('instructions')
            if not (('instructions' in v and ins is None and w.core.null_writer_phase.bound(d,a['id'],a['req_sha']))
                    or (isinstance(ins,str) and w.core.sha_text(ins)==expected)):return
        msgs=[t for t in v['output'] if t['type']=='message']
        if len(msgs)!=1 or any(t['type'] not in ('message','reasoning') for t in v['output']):return
        msg=msgs[0]
        if msg['role']!='assistant' or msg.get('status') not in ('completed','incomplete'):return
        if not isinstance(msg['content'],list) or any(t['type']!='output_text' for t in msg['content']):return
        text=''.join(t['text'] for t in msg['content'])
        finishes.append(msg.get('finish_reason'))
    if not isinstance(text,str) or any(t in text.lower() for t in ('<think','</think','<reasoning','</reasoning')):return
    if any(r not in (None,'stop','length','max_output_tokens') for r in finishes):return
    if any(r in ('length','max_output_tokens') for r in finishes):
        if 'stop' in finishes or v.get('status')=='completed':return
        return 'TRUNCATED'
    if v.get('status')=='incomplete' or (p!='deepseek' and (v.get('status')!='completed' or msg.get('status')!='completed')):return
    if not text.strip():return 'EMPTY'
    if why=='EMPTY_USAGE':return
    if engine.g.c.tok.count(text)>limit or why in ('WRITER_LENGTH','READER_OUTPUT_OVER_LIMIT','RH_VISIBLE'):
        return 'LENGTH'
    if why=='OBSERVED_CHANNEL_reported_output_above_cap':return
    if role=='reader' and parse_prediction(text) is None:return 'FORMAT'

def record_output(d,a,x,kind,why,now):
    k=x['op'];b=x['group'];role=x['role']
    d.execute("insert into px194_output values(?,?,?,?,?,?,?)",(a['id'],k,b,role,kind,why,now))
    if role=='writer':
        d.execute("""insert or ignore into px_impact
             with recursive chain(k,role) as (select k,role from px32_queue where parent=?
             union all select q.k,q.role from px32_queue q join chain c on q.parent=c.k)
             select ?,coalesce(sum(role='writer'),0),coalesce(sum(role='reader'),0) from chain""",(k,k))
    n=one(d,"select count(*) from px194_output where b=? and role=? and kind=? and at>=?",b,role,kind,now-600)[0]
    if n>=3:
        total=one(d,"select count(distinct j) from w2_op where b=? and role=? and settled>=? and state in ('SETTLED','QUARANTINED')",b,role,now-600)[0]
        until=now+900 if n>=5 and n*5>=total else 0
        d.execute("insert into px194_review values(?,?,?,?,?,?,?)",(b,role,kind,now,n,total,until))
        print(RELEASE,'OUTPUT_REVIEW',b,role,kind,n,total,until,flush=True)

def oid_for(k,n):
    return digest([w.VERSION,k,n])

import policy61

def shared_valid61(d,b):
    p=b.split('__')[0]
    return all(one(d,"select calls+?<=reqcap from scope where id=?",one(d,'select count(*) from w2_op where p=?',p)[0] if key==p else one(d,'select count(*)from w2_op')[0],key)[0] for key in (p,'shared','global'))

def mem202(d,x):
    # Entirely new operation key. One real native post and one atomic persisted snapshot before widening.
    if not one(d,'select 1 from px201_op where id=? and k=?',memidentity201(x['group'],x),x['op']):return False
    first=one(d,"select a.k,o.state,o.http,o.estimated,s.image,s.proof from px201_op a join w2_op o on a.k=o.j left join px3_snapshot s on a.k=s.k order by o.sent limit 1")
    if not first:return x['role']=='writer'
    return first[1]=='SETTLED' and first[2]==200 and first[3] is not None and bool(first[4]) and bool(first[5])

def applicable(d,x,state,now,grant):
    k=x['op']
    if x['group'] in LEGACY:return False
    if x['group']==SM30 and not virgin30(x):return False
    if grant!='mock195' and state=='READY' and x['group'] in THIRD and not junction42.gate(sys.modules[__name__],d,x):return False
    if x['group'] in N24 and grant!='mock195':
        if not native24.policy25.permitted(d,x['group'],x['ns']):return False
    if x['group'] in N24 and (not native24.admits(d,x) or (grant!='mock195' and not approved24(x['group']))):return False
    if state=='RETRY_WAIT':return False
    if x['group'] in AC and grant!='mock195' and not fresh211(x) and not virgin30(x):
        if x.get('tag',[])[-1:]!=[V21] or not one(d,"select 1 from px21_fix where k=? and req=?",k,x['sha']):return False
        if one(d,'select 1 from px21_amhold where b=? and root=?',x['group'],x['root']):return False
    if x['group'] in PG215 and not pg_gate215(d,x):return False
    if x['group']=='kimi__mem0_oss' and not mem202(d,x):return False
    if x['group'] in THIRD:
        if x['group'] in AC and x['role']=='writer' and not fresh211(x) and not virgin30(x):
            # Until both operation types have a validated native submission, use one chain only.
            b=x['group']
            if not one(d,"select 1 from px201_native a join px32_queue v using(k) join px3_bind y using(k) where v.b=? and json_extract(y.meta,'$.tag[0]')='evolution' limit 1",b):
                first=one(d,"select ns from px_probe where b=? limit 1",b)
                if first and x['ns']!=first[0]:return False
                if one(d,"select 1 from w2_op where b=? and state in ('SENT','UNKNOWN','QUARANTINED')",b):return False
        if x['model']=='deepseek' and primary4(d):return False
        if x['group'].endswith('__simplemem'):
            if x['group']=='kimi__simplemem' and not virgin30(x) and one(d,'select count(*) from px_probe where b=?',x['group'])[0]>=4 and not one(d,'select 1 from px3_snapshot s join px32_queue q using(k) where q.b=?',x['group']):return False
            if one(d,"select 1 from w2_op where b=? and state='UNKNOWN' and settled>?",x['group'],now-301):return False
            if one(d,"select 1 from w2_op where b=? and state='SENT'",x['group']) and not one(d,"select 1 from px3_snapshot s join px32_queue q using(k) where q.b=? and q.state='DONE'",x['group']):return False
    if not canary(d,x) or one(d,'select 1 from px_choice where k=?',k):return False
    if one(d,'select 1 from px_receipt where k=? and processed is null',k):return False
    if state=='READY':return not one(d,'select 1 from w2_op where j=?',k)
    if state!='RETRY_WAIT' or x['group'] in SECOND or x['group'] in THIRD:return False
    a=one(d,"""select o.*,c.cause,c.proof,c.wire as original,c.grant_sha,c.closed,c.due,c.eligible
               from w2_op o join px_close c on c.oid=o.id and c.k=o.j where o.j=? and o.seq=1""",k)
    if not a or a['state']!='UNKNOWN' or a['eligible']!=1 or a['closed']<a['sent']:return False
    if now<a['due'] or a['due']<a['closed']+300 or a['hold']<=0 or a['estimated'] is not None:return False
    if (a['grant_sha'],a['proof'],a['original'],a['id'])!=(grant,a['pre'],a['req_sha'],oid_for(k,1)):return False
    if (a['p'],a['b'],a['role'])!=(x['model'],x['group'],x['role']):return False
    if a['http'] is not None and not bounded10.infra(a['http'],zlib.decompress(a['raw'])):return False
    if a['http'] is None and a['cause'] not in bounded10.NETWORK:return False
    return (one(d,'select count(*) from w2_op where j=?',k)[0]==1 and
            one(d,"select 1 from w2_job where id=? and proof=? and seq=0 and cp is null and state='UNKNOWN'",k,a['pre']) and
            not one(d,'select 1 from px32 where id=?',k) and not one(d,'select 1 from w2_answer where j=?',k))

def audit(d,engine):
    must(tuple(one(d,'select grant_sha,phase from px32_auth'))==(engine.grant,engine.q.phase),'AUTH_DRIFT')
    packed={x[0]:tuple(x[1:])for x in d.execute('select k,b,p,role,parent from px32_queue')}
    must(packed=={k:(x['group'],x['model'],x['role'],x['prev'])for k,x in engine.q.nodes.items()},'QUEUE_DRIFT')
    must(not one(d,"""select 1 from px32_queue q left join px32 c on c.id=q.k
       left join px_choice h on h.k=q.k left join w2_op o on o.id=h.oid left join w2_job j on j.id=q.k
       where (q.state='DONE') != (c.id is not null) or
       (q.state='DONE' and (o.id is null or o.state!='SETTLED' or o.hold!=0 or j.proof!=o.cp_sha or o.response_sha!=c.receipt))
       or (q.state in ('READY','DONE','SENT','RETRY_WAIT') and exists(select 1 from px32_queue f where f.k=q.parent and f.state!='DONE' and not exists(select 1 from px21_rs y where y.k=f.k)))
       or (q.state='SENT' and not exists(select 1 from w2_op t where t.j=q.k and t.state in ('SENT','RECEIVED'))) limit 1"""),'FRONTIER_DRIFT')
    must(tuple(one(d,'select sha,phase from px195_grant'))==(digest(spec195()),engine.q.b.phase),'AUTH195')
    for p in NORMAL:
        attempts,risk,cost=total195(d,p)
        must(attempts-risk<=NORMAL[p] and risk<=RETRY[p] and cost>=0,'DRIFT195')
    for b in S:
        for seq,amount in d.execute('select seq,count(*) from w2_op where b=? group by seq', (b,)):
            must(seq in (1,2) and 0<amount and (amount<=(S if seq==1 else EXTRA)[b] or seq==1 and b in THIRD and b not in LEGACY and shared_valid61(d,b)),'COUNT_DRIFT')
    for k,n,oid,p,b,role in d.execute('select j,seq,id,p,b,role from w2_op where b in (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',tuple(S)):
        x=engine.q.nodes[k]
        must(oid_for(k,n)==oid and (x['model'],x['group'],x['role'])==(p,b,role),'OP_DRIFT')
    for row in d.execute('select * from px32'):
        x=engine.q.nodes[row[0]]
        must(row[1]==engine.q.part(x['op']).phase and row[2]==x['ns'] and row[3]==x['role'] and row[7]==digest(list(row[:7])),'SNAPSHOT_DRIFT')
        _,proof=engine.q.parent_state(d,x)
        must(row[4]==digest([engine.q.part(x['op']).phase,x['op'],proof]),'CHAIN_DRIFT')

from contextlib import contextmanager

from collections import deque

import threading,time,sqlite3

class WriterTurns:
    def __init__(self,tx):
        self.native=tx
        self.lock=threading.Condition()
        self.q=deque()
        self.holder=None
        self.number=0
        self.recent=deque(maxlen=4096)
    @contextmanager
    def tx(self,wait=45):
        ident=threading.get_ident()
        begin=time.monotonic()
        with self.lock:
            if self.holder==ident:raise RuntimeError('nested ledger transaction')
            me=self.number; self.number+=1;self.q.append(me)
            try:
                if not self.lock.wait_for(lambda:self.q[0]==me,timeout=wait):
                    raise sqlite3.OperationalError('database is locked')
            except BaseException:
                self.q.remove(me)
                self.lock.notify_all()
                raise
            self.holder=ident
        admitted=time.monotonic()
        try:
            with self.native()as d:
                yield d
        finally:
            with self.lock:
                if self.q[0]!=me or self.holder!=ident:
                    raise RuntimeError('ownership drift')
                self.recent.append((me,admitted-begin,time.monotonic()-admitted))
                self.holder=None
                self.q.popleft()
                self.lock.notify_all()

def schema215(d):
    d.execute('create table if not exists px215_edge(b,node,proof,primary key(b,node))')
    d.execute('create table if not exists px215_slot(slot primary key,k unique not null,req,prior)')
    d.execute('create table if not exists px215_local(k text primary key,b text not null,why text not null,at real not null)')

def localized215(d,x,why,now):
    b=x['group'];k=x['op']
    if x['model']!='gpt' or not b.startswith('gpt__') or why not in ('HTTP_INFRA_502','HTTP_INFRA_503','HTTP_INFRA_504','TimeoutError'):return False
    if not one(d,"select 1 from w2_op where j=? and b=? and p='gpt' and state='UNKNOWN' and reason=? and seq=1",k,b,why):return False
    if one(d,"select 1 from px32_event e left join px32_queue q on q.k=e.k where e.p='gpt' and e.at>=? and e.event not like 'UP%' and (q.b is null or q.b<>? or e.event not in ('HTTP_INFRA_502','HTTP_INFRA_503','HTTP_INFRA_504','TimeoutError'))",now-300,b):return False
    if one(d,"select 1 from px32_guard where p='gpt' and (held is not null or until_at>?)",now):return False
    # Keep the existing global breaker when there is no independent evidence of a healthy channel.
    if not one(d,"select 1 from w2_op where p='gpt' and b<>? and state='SETTLED' and http=200 and settled>=? and reason is null limit 1",b,now-300):return False
    d.execute('insert into px215_local values(?,?,?,?)',(k,b,why,now))
    n=one(d,"select count(*) from px215_local where b=? and at>=?",b,now-900)[0]
    d.execute("insert into px194_review values(?,?,?,?,?,?,?)",(b,x['role'],'V215_LOCAL_'+why,now,n,n,now+(300 if n==1 else 900)))
    return True

import sys

import hashlib,json,zlib

def verify(ok):
    if not ok:raise ValueError("unverified callback")

def rawsha(b):return hashlib.sha256(b).hexdigest()

def handback(f,d,x,wire,phase,native_op):
    verify(d.in_transaction and x['role']=='writer' and x['group'] in f.NATIVE214)
    b=x['group'];p,m=b.split('__')
    verify(m in ('transmem','graphiti','hindsight','pgmem') and p==x['model'] and x['ns']==f.namespace3(b,x['root']))
    tag=x['tag'];k=x['op']
    verify(tag[0]==m and tag[-1]==native_op and k==f.key3(x['ns'],tag))
    verify(len(native_op)==64 and all(c in '0123456789abcdef' for c in native_op))
    rows=d.execute("""select o.id,o.state,o.seq,o.hold,o.estimated,o.provider,o.wire,o.req_sha,o.raw,
           o.response_sha,o.cp_sha,o.pre,r.body,r.sha,r.processed,t.meta,t.z,t.proof,u.amount,u.usage,j.cp
           from w2_op o join px_choice c on c.k=o.j and c.oid=o.id
           join px_receipt r on r.pos=c.pos and r.k=c.k and r.oid=o.id and r.http=200
           join px3_bind t on t.k=o.j join px32_usage u on u.oid=o.id
           join px32_queue q on q.k=o.j and q.b=o.b and q.p=o.p and q.role=o.role and q.state='DONE'
           join w2_job j on j.id=o.j and j.b=o.b and j.p=o.p and j.state='COMPLETED' and j.proof=o.cp_sha and j.seq=o.seq
           where o.j=? and o.p=? and o.b=? and o.role='writer' and o.http=200
           and o.reason is null and u.reason is null and q.parent=? and j.q=?""",(k,p,b,x['prev'],k)).fetchall()
    verify(len(rows)==1 and d.execute('select count(*) from w2_op where j=?',(k,)).fetchone()[0]==1)
    oid,state,seq,hold,cost,provider,zw,req,zr,rsp,cp,pre,archive,sig,result,meta,z,proof,amount,usage,value=rows[0]
    verify(state==result=='SETTLED' and seq==1 and oid==f.oid_for(k,seq) and hold==0 and provider)
    verify(cost==amount and type(cost)==int and cost>0 and json.loads(meta)==x)
    verify(req==x['sha']==f.digest(wire)==rawsha(zlib.decompress(zw))==rawsha(zlib.decompress(z)))
    verify(proof==f.digest([x,rawsha(z)]) and rsp==sig==rawsha(zlib.decompress(zr))==rawsha(zlib.decompress(archive)))
    a=json.loads(zlib.decompress(zr));u=json.loads(usage)
    verify(a.get('id')==provider and a.get('model') in ({wire['model'],'deepseek-v4-pro-0813'} if p=='deepseek' else {wire['model']}))
    verify(not a.get('error') and not a.get('incomplete_details') and a.get('status')in(None,'completed'))
    i,o=u['input_tokens'],u['output_tokens']
    verify(type(i)==type(o)==int and i>=0 and 0<o and (b in f.PG215 or o<=x['limit'] or (b=='kimi__transmem' and x['role']=='writer' and any(t.get('type')=='reasoning' for t in a['output']) and f.pg_validate218(x,wire,a,dict(mem0_wave2=True),f.native24.active.tok58)==value)) and x['limit']==wire.get('max_output_tokens',wire.get('max_tokens')))
    if b==off28.DS and x['ns'] in off28.ALLOWED and d.execute('select 1 from official28 where oid=?',(oid,)).fetchone():
        off28.audit(d,oid,wire,'writer')
        verify(a['usage']==u and off28.text(a,wire,'writer')==value)
    elif p=='deepseek':
        ch=a['choices'];msg=ch[0]['message']
        verify(len(ch)==1 and ch[0]['finish_reason']=='stop' and msg['role']=='assistant' and msg['content']==value)
        verify(not any(msg.get(k)for k in ('tool_calls','function_call','refusal')) and (b in f.PG215 or not msg.get('reasoning_content')))
        verify((i,o)==(a['usage']['prompt_tokens'],a['usage']['completion_tokens']))
    else:
        verify(a['usage']==u and a.get('status')=='completed')
        msgs=[item for item in a['output'] if item['type']=='message']
        verify(len(msgs)==1 and msgs[0]['role']=='assistant' and msgs[0].get('status','completed')=='completed')
        verify(all(y['type']=='output_text' for y in msgs[0]['content']) and ''.join(y['text'] for y in msgs[0]['content'])==value)
    verify(value.strip() and cp==f.digest([k,seq,oid,rsp,value]))
    px=d.execute('select * from px32 where id=?',(k,)).fetchone()
    verify(f.state3(px) and list(px[1:7])==[phase,x['ns'],'writer',pre,value,rsp] and px[8] is None)
    if x['prev']==f.digest([x['ns'],'root']):link=f.digest([phase,x['prev']])
    else:
        parent=d.execute('select * from px32 where id=?',(x['prev'],)).fetchone()
        verify(f.state3(parent) and tuple(parent[1:4])==(phase,x['ns'],'writer'))
        link=parent[7]
    verify(pre==f.digest([phase,k,f.digest([link,x['state'],req])]))
    return dict(op=native_op,request_sha=req,response_sha=rsp,receipt_id=provider,amount_nano=cost,
                input_tokens=i,output_tokens=o,state='SETTLED',http=200,complete=True,text=value,
                sha=rawsha(value.encode()),proof=px[7])

def pg_plan215(b):
    a=AUTH3['groups'][b]
    require3(b in PG215 and a['method']=='PGMem' and a['questions']==589 and a['calls']==13353,'PG_AUTH')
    for name,h in PGDEPS.items():file3(PGOLD/name,h)
    file3(PGDIR.parent/'v218_32k_20261219/pg_worker.py',PG_CODE)
    file3(V25/'pg_worker66.py',FILES25['pg_worker66.py'])
    j=json.loads(zlib.decompress(file3(PGOLD/(b+'.plan.z'),PG215[b])))
    require3(j['group']==b and j['approval']==P3 and j['targets']==a['targets'] and len(j['readers'])==589,'PG_GROUP')
    return j

def pg_slot215(d,x):
    # The logical slot never includes the request hash, relaunch, PID or mutable state.
    b=x['group'];tag=x['tag'];ns=x['ns'];k=x['op']
    require3(b in PG215 and k==key3(ns,tag)and ns==namespace3(b,x['root']),'PG_SCOPE')
    slot=tag[:-1] if x['role']=='writer' else tag
    identity=digest([P3,b,ns,slot])
    d.execute("insert or ignore into px215_slot values(?,?,?,?)",(identity,k,x['sha'],x['state']))
    require3(tuple(one(d,"select k,req,prior from px215_slot where slot=?",identity))==(k,x['sha'],x['state']),'PG_DUPLICATE_SLOT')

def pg_identity216(d,x):
    # The operation and slot include the frozen model, namespace, native node and phase.
    b=x['group'];ns=x['ns'];k=x['op'];tag=x['tag']
    if b not in PG215 or x['model']!=b.split('__')[0] or ns!=namespace3(b,x['root']) or k!=key3(ns,tag):return False
    if x['role']=='writer':
        if len(tag)!=5 or tag[0]!='pgmem' or tag[2] not in ('pre','post','finalize') or type(tag[3])!=int or tag[3]<1:return False
        slot=tag[:-1]
    elif x['role']=='reader' and tag==['reader',x['q']]:slot=tag
    else:return False
    return bool(one(d,"select 1 from px215_slot where slot=? and k=? and req=? and prior=?",digest([P3,b,ns,slot]),k,x['sha'],x['state']))

def held217(d,b,ns):
    pin=PG217.get(ns)
    if not pin:return bool(one(d,'select 1 from px21_hold where b=? and ns=?',b,ns))
    h=list(d.execute("select b,q,kind,at from px21_hold where b=? and ns=?",(b,ns)))
    if len(h)!=1 or tuple(h[0])!=pin[:4]:return True
    if one(d,"select 1 from px32_event where k=? and event like 'PG217_STOP_%'",pin[4]):return True
    return not one(d,"select 1 from px32_queue where k=? and b=? and state in ('READY','DONE')",pin[4],b)

def resume217(t,e,b,ns,route,fin):
    # Only incomplete turns. Sealed turns keep the existing px215_edge path.
    if getattr(e,'mock_driver',None):return {}
    work=PGDIR/'checkpoints'/ns
    todo={v for v in route if not (work/(digest([v,'finalize' if v==fin else 'post'])+'.done')).exists()}
    if not todo:return {}
    partial={}
    with read211(e) as d:
        for k,st,meta,z,proof,parent in d.execute("""select v.k,v.state,x.meta,x.z,x.proof,v.parent from px_launch l
                join px32_queue v using(k) join px3_bind x using(k) where l.ns=? and v.b=? and v.role='writer'""",(ns,b)):
            x=json.loads(meta)
            tag=x['tag']
            if tag[1] not in todo:continue
            require3(x==t.nodes[k] and x['ns']==ns and x['op']==k and x['group']==b and parent==x['prev'] and
                     pg_identity216(d,x) and proof==digest([x,hashbytes(z)]) and z==t.z[k] and
                     x['sha']==hashbytes(zlib.decompress(z)),'PG217_BIND')
            require3(st in ('READY','DONE'),'PG217_PROTECTED')
            rec=None
            if st=='READY':
                require3(not one(d,'select 1 from w2_op where j=?',k) and not one(d,'select 1 from w2_job where id=?',k)
                         and not one(d,'select 1 from px3_snapshot where k=?',k) and not one(d,'select 1 from px_receipt where k=?',k),'PG217_UNCERTAIN')
            else:rec=handback(sys.modules[__name__],d,x,t.build(k,None),t.phase,tag[-1])
            partial.setdefault(tag[1]+tag[2],[]).append(dict(x=x,receipt=rec and rec['response_sha']))
    for rows in partial.values():
        rows.sort(key=lambda a:a['x']['tag'][3])
        for i,r in enumerate(rows,1):
            x=r['x'];k=x['op']
            require3(x['tag'][3]==i,'PG217_GAP')
            ev=t.snapshot(e,k) if r['receipt'] else None
            if ev:
                require3((ev['binding'],ev['job'],ev['receipt'])==(x['sha'],k,r['receipt']) and ev['key']==ev['after']['key'],'PG217_COMMIT')
            else:require3(i==len(rows),'PG217_ORDER')
            r['saved']=ev
    return partial

def forbidden217(d,p,k,raw,http,now):
    if http!=502:return
    try:err=json.loads(raw)['error']
    except Exception:return
    if not isinstance(err,dict) or err.get('type')!='upstream_error' or err.get('message')!='Upstream access forbidden, please contact administrator':return
    last=one(d,"select max(at) from px32_event where p=? and event='V217_ACCESS_FORBIDDEN'",p)[0]
    d.execute("insert into px32_event values(?,?,?,?)",(now,k,p,'V217_ACCESS_FORBIDDEN'))
    d.execute("update px32_guard set until_at=max(coalesce(until_at,0),?) where p=?",(now+1800,p))
    if last and now>=last+1800 and not one(d,"select 1 from w2_op where p=? and sent>? and state='SETTLED' and http=200",p,last):
        d.execute("update px32_guard set held=coalesce(held,'V217_ACCESS_FORBIDDEN') where p=?",(p,))

def pg_validate218(x,wire,r,options,tok):
    p=x['model'];limit=x['limit'];role=x['role']
    must(limit==wire.get('max_output_tokens',wire.get('max_tokens')),'CONFIG')
    if role=='writer':must(native24.valid(x,wire) if x['group'] in N24 else valid_pg215(p,wire,x['tag']),'CONFIG')
    else:must(role=='reader' and limit==256,'CONFIG')
    must(not r.get('incomplete_details') and r.get('finish_reason') in (None,'stop') and not r.get('error'),'INCOMPLETE')
    if x['group']==off28.DS and x['ns'] in off28.ALLOWED and not options.get('relay30'):
        if role=='reader':must(wire==w.v12.ds.wire_for(wire['messages'],role),'RH_WIRE')
        text=off28.text(r,wire,role)
    elif p=='deepseek':
        if role=='reader':must(wire==w.v12.ds.wire_for(wire['messages'],role),'RH_WIRE')
        must(r.get('model') in w.v12.ds.RETURN_IDS and r.get('status') in (None,'completed'),'MODEL_DRIFT')
        must(r.get('thinking') in (None,{'type':'disabled'}) and r.get('reasoning_effort') in (None,'none'),'PARAMETER_DRIFT')
        if role=='writer':must(r.get('temperature') in (None,wire['temperature']),'PARAMETER_DRIFT')
        ch=r['choices'];must(len(ch)==1 and ch[0].get('finish_reason')=='stop','FINISH')
        msg=ch[0]['message'];detail=r['usage'].get('completion_tokens_details')
        must(msg.get('role')=='assistant' and not any(a.get(k)for a in (msg,ch[0],r) for k in ('reasoning_details','thinking_content','tool_calls','function_call','refusal')),'RH_AMBIGUOUS')
        must(not any(a.get('reasoning_content') for a in (ch[0],r)) and not any(a.get(k)for a in (ch[0],msg)for k in ('reasoning','thinking')),'RH_AMBIGUOUS')
        must(detail is None or type(detail)==dict,'DETAILS')
        u=w.chat.usage(r)
        nums=[a['reasoning_tokens']for a in (detail or {},r['usage'],r) if a.get('reasoning_tokens')is not None]
        must(all(type(n)==int and 0<=n<=u['output_tokens'] and n==nums[0]for n in nums),'RH_USAGE')
        text=w.visible.check(dict(r,model=w.v12.ds.MODEL),role,w.chat.request(wire['messages'],w.v12.ds.CAP[role]),u,parse_prediction,tok)
        must(text==msg['content'],'RH_TEXT')
    else:
        must(all(t.get('finish_reason')in(None,'stop')for t in r['output']),'INCOMPLETE')
        detail=r['usage'].get('output_tokens_details') or {}
        n=detail.get('reasoning_tokens')
        must(n is None or (type(n)==int and 0<=n<=r['usage']['output_tokens']),'RH_USAGE')
        # Existing validator uses its cap for reported tokens on GPT, and 4096 as a Kimi operation family.
        # Retain all protocol checks. The actual output limit is enforced below, on the returned text.
        cap=(4096 if p=='kimi' else max(limit,r['usage']['output_tokens'])) if role=='writer' else limit
        text=w.core.check_response(p,role,r,cap,tokenizer=tok,**options)
    must(not any(k in text.lower() for k in ('<think','</think','<reasoning','</reasoning')),'RH_AMBIGUOUS')
    must(0<tok.count(text)<=limit,'WRITER_LENGTH' if role=='writer' else 'READER_OUTPUT_OVER_LIMIT')
    return text

def safe218(d,b,ns,q,plan):
    if one(d,'select 1 from px3_target where b=? and q=?',b,q):return
    n,end,fin,rd=plan['readers'][q]
    require3(n==ns and fin==digest([end,'finalize-copy']) and rd==digest([end,'query-copy',q]),'PG218_SCOPE')
    path={fin};node=end
    while node!=ns:
        event=plan['events'][node]
        require3(event[1]==ns and digest(event)==node and node not in path,'PG218_PATH')
        path.add(node);node=event[0]
    historical=BRANCH218.get(b,{}).get(ns,[])
    new28=pgrepair65.valid(sys.modules[__name__],d,b,ns,q,path)
    resume28=pgrepair65.lookup(b,ns,q)
    if resume28 and not new28:return
    bound=None if new28 else V22_ROUTES.get(ns)
    if new28:historical=resume28['questions']
    if bound and b=='gpt__pgmem':
        pin=PG_PINS23.get(q)
        if not pin or slot23_invalid(pin,b,ns,path,fin):return
    if bound:
        if b!=bound['panel'] or q not in bound['questions'] or bound['node'] not in path:return
        if one(d,'select 1 from w2_job where b=? and q=?',b,q):return
        if one(d,'select 1 from px215_slot where slot=?',digest([P3,b,ns,['reader',q]])):return
        historical=bound['questions']
    recovered=one(d,"select 1 from px218_prior where ns=? and b=?",ns,b)
    if not recovered and q not in historical and one(d,'select 1 from px21_hold where ns=? and b=?',ns,b):return
    for meta,state,sealed,k in d.execute("""select t.meta,v.state,h.k is not null,v.k from px_launch l join px32_queue v using(k)
     join px3_bind t using(k) left join px3_snapshot h using(k) where l.ns=? and v.b=? and
     (v.state!='DONE' or (v.role='writer' and h.k is null))""",(ns,b)):
        x=json.loads(meta)
        if state in ('UNKNOWN','SENT','RETRY_WAIT'):return
        if x['role']=='reader':
            if x['q']==q:return
        elif x['tag'][1] in path and (state not in ('DONE','READY') or (state=='DONE' and not sealed and (bound or k not in RESTORE218 and not(new28 and k==resume28['j'])))):return
    return path

def pg_gate215(d,x):
    k=x['op'];b=x['group']
    if not pg_identity216(d,x):return False
    if one(d,"select 1 from w2_op where j=?",k) or one(d,"select 1 from w2_job where id=?",k):return False
    active=live218.get(x['ns'])
    if active:
        if x['role']=='reader' and x['q']!=active[0]:return False
        if x['role']=='writer' and x['tag'][1] not in active[1]:return False
    elif held217(d,b,x['ns']) and not rebuilt30(d,x):return False
    if x['role']=='writer' and k not in pg_bound217:return False
    if x['role']=='reader' and one(d,"select 1 from w2_job where b=? and q=?",b,x['q']):return False
    for old,state,hold,meta,z,proof in d.execute("""select o.j,o.state,o.hold,t.meta,t.z,t.proof
        from w2_op o left join px3_bind t on t.k=o.j
        where o.b=? and o.req_sha=? and o.state!='SETTLED'""",(b,x['sha'])):
        # Never infer a new operation solely because the request has another ID.
        if state not in ('UNKNOWN','SENT','RECEIVED') or not hold or not meta or x['role']!='writer':return False
        y=json.loads(meta)
        if proof!=digest([y,hashbytes(z)]) or hashbytes(zlib.decompress(z))!=x['sha']:return False
        if y['group']!=b or y['role']!='writer' or y['op']!=old or y['sha']!=x['sha'] or not pg_identity216(d,y):return False
        if not junction42.independent(sys.modules[__name__],x,y) or y['tag'][1]==x['tag'][1] or y['tag'][-1]==x['tag'][-1]:return False
        if state in ('SENT','RECEIVED'):
            if not one(d,"select 1 from px32_queue q join w2_op a on a.j=q.k where q.k=? and q.b=? and q.state='SENT' and q.parent=? and a.seq=1 and a.state=? and a.reason is null",old,b,y['prev'],state):return False
            continue
        if not one(d,"select 1 from px32_queue where k=? and b=? and state='UNKNOWN' and parent=?",old,b,y['prev']):return False
        if not one(d,"select 1 from px21_hold where b=? and ns=? and kind='UNKNOWN'",b,y['ns']):return False
    return True

def pg_roots216(t,e,b):
    with read211(e) as d:
        held={r[0]for r in d.execute("select ns from px21_hold where b=?",(b,)) if held217(d,b,r[0])}
        eligible217={r for r in GRAPH3 if namespace3(b,r) in PG217 and namespace3(b,r) not in held and
            set(GRAPH3[r]['routes'])-{a[0]for a in d.execute('select q from px3_target where b=? and ns=?',(b,namespace3(b,r)))} }
        held.update(r[0]for r in d.execute("""select json_extract(t.meta,'$.ns') from px32_queue v join px3_bind t using(k)
            where v.b=? and v.state not in ('READY','DONE')""",(b,)))
    roots=t.roots4(e,b)
    roots=sorted(eligible217-set(roots))+roots
    require3(len(roots)==len(set(roots)),'PG_ROOT_COLLISION')
    return [r for r in roots if namespace3(b,r) not in held]

def pg_lanes216(b,n):
    return min(n,cap.CAP[b.split('__')[0]],4) # cap local PG cold restores, not HTTP

@contextmanager
def pg_child215(base):
    import select
    env=dict(PATH='/usr/bin:/bin',LANG='C.UTF-8',PYTHONHASHSEED='0',OMP_NUM_THREADS='1',OPENBLAS_NUM_THREADS='1',MKL_NUM_THREADS='1',TOKENIZERS_PARALLELISM='false',HF_HUB_OFFLINE='1',TRANSFORMERS_OFFLINE='1')
    run=PGOLD/'pg_fast/bin/python'
    with tempfile.TemporaryDirectory(dir=PGDIR)as t:
        proc=subprocess.Popen([str(run),'-B','-u',str(V25/'pg_worker66.py'),str(base)],env=env,cwd=t,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL)
        def rpc(v):
            proc.stdin.write(canonical(v).encode()+b'\n');proc.stdin.flush()
            require3(select.select([proc.stdout],[],[],240)[0],'PG_CHILD_TIMEOUT')
            a=json.loads(proc.stdout.readline())
            if a.get('kind')=='error':raise Block3('PG_NATIVE_'+a['error']+'_'+str(a['where'][-2:]))
            return a
        try:yield rpc
        finally:
            proc.stdin.close()
            proc.wait(timeout=60)

def pg_one215(t,e,b,root,q,plan,rpc):
    ns=namespace3(b,root);p=b.split('__')[0]
    h=GRAPH3[root]['routes'][q];obj=t.c.questions[q]
    hist=list(t.c.contexts[obj.shared_context_id][:obj.end_index])
    require3(digest(hist)==h[3]==t.c.meta[q]['visible_history_sha256'] and len(hist)==h[2],'PG_HISTORY')
    n,end,fin,rd=plan['readers'][q]
    require3(n==ns and fin==digest([end,'finalize-copy']) and rd==digest([end,'query-copy',q]),'PG_PLAN')
    route=[fin];node=end
    while node!=ns:
        route.append(node);event=plan['events'][node]
        require3(digest(event)==node and event[1]==ns,'PG_EVENT')
        node=event[0]
    route.reverse()
    prev=digest([ns,'root']);idx=0
    init=dict(panel=p,qid=q,root=root,ns=ns,history=hist,question=obj.question,options=obj.options_raw)
    anchors=resume217(t,e,b,ns,route,fin)
    pending={row['x']['op']:row for v in anchors.values() for row in v}
    init['resume']=anchors
    msg=rpc(init)
    while True:
        if e.stop() or e.halt.is_set():raise Block3('STOP')
        require3(shutil.disk_usage(PGDIR).free>=12*2**30,'PG_DISK')
        kind=msg['kind']
        if kind=='reader':
            require3(idx==len(route) and msg['q']==q and msg['node']==fin and msg['prev']==prev and msg['state']==completed,'PG_FINAL')
            k=t.reader(e,b,root,q,prev,msg['state'],[msg['body']])
            t.wait(e,k)
            return
        require3(idx<len(route),'PG_ROUTE')
        node=route[idx]
        if kind=='resume217':
            k=msg['job'];r=pending.pop(k);x=r['x']
            require3(r['saved'] and msg['sha']==digest(r['saved']) and msg['prev']==prev==x['prev'] and msg['node']==node==x['tag'][1],'PG217_ACK')
            prev=k;msg=rpc(dict(resumed=k));continue
        if kind in ('restore','boundary'):
            require3(not any(a['x']['tag'][1]==node for a in pending.values()),'PG217_MISSING')
            v=msg['data'];bind=v['bind'];stamp=digest(v)
            require3(bind[:2]==[ns,node] and bind[-1]==('finalize' if node==fin else 'post') and v['image']['key'][5:7]==[ns,node],'PG_BOUNDARY')
            if kind=='restore':
                require3(bind[2]==prev,'PG_ANCESTOR')
                with read211(e)as d:
                    require3(one(d,'select 1 from px215_edge where b=? and node=? and proof=?',b,node,stamp),'PG_EDGE')
                    if v['last']!=digest([ns,'root']):
                        valid21(d,v['last'])
                        require3(one(d,"select 1 from px3_snapshot where k=? and ns=?",v['last'],ns),'PG_NATIVE_PROOF')
                prev=v['last'];reply={'restored':stamp}
            else:
                require3(v['last']==prev,'PG_STEP')
                with e.g.tx()as d:
                    d.execute("insert or ignore into px215_edge values(?,?,?)",(b,node,stamp))
                    require3(one(d,'select 1 from px215_edge where b=? and node=? and proof=?',b,node,stamp),'PG_EDGE_DRIFT')
                reply={'saved':stamp}
            completed=v['image']['graph_sha'];idx+=1;msg=rpc(reply);continue
        require3(kind=='writer' and msg['node']==node and msg['prev']==prev,'PG_NODE')
        a=msg['task'];key=msg['prior']['key'];op=a['op'];wire=a['body']
        require3(key[2:7]==[PG215[b],p,'PGMem',ns,node] and key[-2:]==[msg['idx'],a['stage']] and key[-3]==a['phase'] and a['phase'] in (('finalize',) if node==fin else ('pre','post')),'PG_TAG')
        require3(a['group']==b and a['panel']==p and op==digest(key) and a['request_sha']==digest(wire) and msg['prior']['graph_sha']==key[7],'PG_HASH')
        tag=['pgmem',node,a['phase'],msg['idx'],op]
        k=key3(ns,tag)
        if k in pending:
            require3(not pending.pop(k)['saved'],'PG217_ALREADY_COMMITTED')
        require3(not any(a['x']['tag'][1]==node for a in pending.values()),'PG217_ORDER')
        pgrepair65.confirm(sys.modules[__name__],b,ns,q,prev,tag,digest(msg['prior']),wire,msg.get('iso'))
        pin22=None if pgrepair65.lookup(b,ns,q) else V22_ROUTES.get(ns)
        if pin22 and not getattr(e,'mock_driver',None):
            require3(q in pin22['questions'] and b==pin22['panel'],'V22_SCOPE')
            if b=='gpt__pgmem':
                pin=PG_PINS23[q]
                if node==pin['node'] and a['phase']==pin['phase'] and msg['idx']==1:
                    require3(pin['parent']==prev and pin['request']==a['request_sha'] and pin['slot']==digest([P3,b,ns,tag[:-1]]),'PG23_FRONTIER')
            if node==pin22['node'] and a['phase']==pin22['phase'] and msg['idx']==1:
                require3(prev==pin22['parent'] and a['request_sha']==pin22['sha'] and
                         digest([P3,b,ns,tag[:-1]])==pin22['slot'],'V22_FRONTIER')
        k=t.enqueue(e,b,root,tag,prev,digest(msg['prior']),wire)
        pg_bound217.add(k)
        try:t.wait(e,k)
        finally:pg_bound217.discard(k)
        with read211(e)as d:
            rec=handback(sys.modules[__name__],d,t.nodes[k],wire,t.phase,op)
        m=rpc(dict(rec,prev=prev,job=k))
        require3(m['kind']=='commit','PG_COMMIT')
        im=m['proof']
        require3(im['prior']==msg['prior']['proof'] and im['job']==k and im['receipt']==rec['response_sha'] and im['binding']==digest(wire) and im['after']['key']==im['key'] and im['key'][2:7]==key[2:7],'PG_NATIVE_BIND')
        pgrepair65.commit(sys.modules[__name__],b,ns,q,k,im)
        t.snapshot(e,k,im)
        prev=k;msg=rpc(dict(committed=digest(im)))

def may_continue22(d,b,ns,target,ex):
    # Do not generalize to channel, SQLite, protocol, funds or timeout failures.
    if ns not in V22_ROUTES or b!=V22_ROUTES[ns]['panel'] or not isinstance(ex,Block3):return False
    if str(ex) not in ("PG_NATIVE_ValueError_[['pg211.py', 146], ['pg211.py', 9]]","PG_NATIVE_ValueError_[['pg211.py', 157], ['pg211.py', 9]]"):return False
    q,path=target
    if q not in V22_ROUTES[ns]['questions']:return False
    rows=[]
    for meta,op,vs,os,http,hold,estimated,proof,req,resp in d.execute(
        '''select t.meta,v.k,v.state,o.state,o.http,o.hold,o.estimated,h.k,o.req_sha,o.response_sha
           from px_launch l join px32_queue v using(k) join px3_bind t using(k)
           left join w2_op o on o.j=v.k left join px3_snapshot h on h.k=v.k
           where l.ns=? and v.b=? and (v.state!='DONE' or (v.role='writer' and h.k is null))''',(ns,b)):
        if vs in ('UNKNOWN','READY','SENT','RETRY_WAIT') or os in ('UNKNOWN','SENT','RECEIVED'):return False
        x=json.loads(meta)
        if x['role']!='writer' or x['tag'][1] not in path:continue
        if not (x['op']==op and x['sha']==req and vs=='DONE' and os=='SETTLED' and http==200 and
                hold==0 and estimated is not None and resp and not proof and pg_identity216(d,x)):return False
        rows.append(op)
    return len(rows)==1

def pg_start215(t,e,b):
    import queue
    try:
        plan=pg_plan215(b)
        jobs=queue.Queue()
        eligible=pg_roots216(t,e,b)
        with read211(e) as d:
            allow=set(BRANCH218.get(b,{}))|{v[0]for v in d.execute("select ns from px218_prior where b=?",(b,))}
        allow.update(ns for ns,pin in V22_ROUTES.items() if pin['panel']==b)
        allow.update(pgrepair65.names.get(b,()))
        eligible+=sorted(r for r in GRAPH3 if namespace3(b,r) in allow and r not in eligible)
        for root in eligible:jobs.put(root)
        count=pg_lanes216(b,len(eligible))
        print('PG216_ELIGIBLE',b,len(eligible),count,flush=True)
        if not count:return
        def lane():
            while not jobs.empty() and not e.stop() and not e.halt.is_set():
                try:root=jobs.get_nowait()
                except queue.Empty:return
                ns=namespace3(b,root)
                with read211(e)as d:
                    if limited(d,b,time.time()) or not quota(d,b,1):return
                    done={r[0]for r in d.execute('select q from px3_target where b=? and ns=?',(b,ns))}
                    if ns not in allow and held217(d,b,ns):continue
                questions=sorted(set(GRAPH3[root]['routes'])-done,key=lambda key:(GRAPH3[root]['routes'][key][2],key))
                if not questions:continue
                def remaining():
                    for qid in questions:
                        if e.stop() or e.halt.is_set():return
                        with read211(e) as d:
                            if limited(d,b,time.time()) or not quota(d,b,1):return
                            path=safe218(d,b,ns,qid,plan)
                        if path:yield qid,path
                stream=remaining()
                while True:
                    target=None
                    try:
                        target=next(stream,None)
                        if target is None:break
                        with pg_child215(PGDIR/'checkpoints') as rpc:
                            while target is not None:
                                qid,path=target
                                require3(ns not in live218,'PG218_DUP')
                                live218[ns]=(qid,path)
                                try:pg_one215(t,e,b,root,qid,plan,rpc)
                                finally:live218.pop(ns,None)
                                target=next(stream,None)
                    except Exception as ex:
                        if e.stop() or e.halt.is_set():return
                        failed=target[0] if target else questions[0]
                        t.issue3(e,b,root,failed,ex)
                        with read211(e)as d:
                            if not pg_verified215(d,b):return
                            if not target or not may_continue22(d,b,ns,target,ex):break
                        continue
                    break
        def pg_verified215(d,b):
            return one(d,"select 1 from px3_snapshot h join px32_queue v using(k) where v.b=? and v.state='DONE' limit 1",b)
        first=threading.Thread(target=lane,daemon=True);first.start()
        while first.is_alive() and not e.stop() and not e.halt.is_set():
            with read211(e)as d:
                if pg_verified215(d,b):break
            time.sleep(2)
        if not first.is_alive()or e.stop()or e.halt.is_set():return
        for _ in range(count-1):
            if jobs.empty() or e.stop() or e.halt.is_set():return
            time.sleep(1.5)
            if e.stop() or e.halt.is_set():return
            threading.Thread(target=lane,daemon=True).start()
    except Exception as ex:print('PG_GROUP_HOLD',b,type(ex).__name__,flush=True)

def valid_pg215(p,v,tag):
    if tag[0]!='pgmem' or len(tag)!=5 or type(tag[3])!=int or not 1<=tag[3]<=11:return False
    if v.get('temperature')!=.7 or v.get('top_p')!=1 or v.get('stream') is not False:return False
    if p=='deepseek':
        if set(v)!=set('model messages max_tokens temperature top_p stream reasoning_effort thinking response_format'.split()):return False
        if v['model']!=w.v12.ds.MODEL or v['reasoning_effort']!='none' or v['thinking']!={'type':'disabled'} or v['response_format'].get('type')!='json_schema':return False
        s=v['response_format']['json_schema'];msgs=v['messages']
    else:
        if v.get('reasoning')!={'effort':'none'} or v['text']['format']['type']!='json_schema':return False
        s=v['text']['format'];msgs=v['input']
    return s['strict'] is True and s['name'].startswith('pgmem_') and [a['role'] for a in msgs]==['system','user'] and all(isinstance(a['content'],str) for a in msgs)

def validate23(x,wire,r,options,tok):
    spec=SM_ALL24[x['op']]
    must(x['group']==SM23 and x['model']=='gpt' and x['role']=='writer' and x['tag']==['window',spec['node']] and x['root']==spec['root'],'SM23_KEY')
    must(wire['max_output_tokens']==x['limit']==4096 and digest(wire)==spec['req']==x['sha'],'SM23_BIND')
    must(r['status']=='completed' and r['usage']['output_tokens']==spec['out'] and all(t.get('finish_reason')in(None,'stop')for t in r['output']),'SM23_END')
    text=w.core.check_response('gpt','writer',r,spec['out'],tokenizer=tok,**options)
    must(tok.count(text)==spec['visible']<=4096 and not any(t in text.lower()for t in ('<think','</think','<reasoning','</reasoning')),'SM23_VISIBLE')
    return text

def migrate23(d,t):
    must(d.in_transaction,'SM23_TX')
    d.execute('create table if not exists px23_archive(k primary key,oid unique,resp,req,amount,history,proof)')
    d.execute('create table if not exists px23_failed(b,ns,q,why,at,primary key(b,ns,q))')
    d.execute('create table if not exists px24_failed(b,ns,q,why,at,primary key(b,ns,q))')
    for k,s in SM_ALL24.items():
        x=t.nodes[k];ns=x['ns'];root=x['root'];oid=oid_for(k,1)
        must(k==x['op']==key3(ns,x['tag']) and ns==namespace3(SM23,root) and x['group']==SM23 and root==s['root'],'SM23_ID')
        batch=[(a,b) for a,b in d.execute("select q,kind from px21_live where b=? and ns=?",(SM23,ns))]
        paths=set(s['questions'])
        if k in SM_RESTORE24:
            batch=[(q,'QUARANTINED') for q, in d.execute("select q from px23_failed where b=? and ns=? and why='QUARANTINED'",(SM23,ns)) if q in paths]
        must(paths=={q for q,why in batch if why=='QUARANTINED'} and all(s['node'] in route3(GRAPH3[root],root,q,True) for q in paths),'SM23_BOUNDARY')
        rows=list(d.execute("""select o.id,o.req_sha,o.response_sha,o.estimated,o.hold,o.wire,o.raw,o.state,o.reason,o.cp_sha,
                 v.state,j.state,j.seq,j.proof,j.cp,u.reason,r.processed,r.pos,u.usage,o.pre
            from w2_op o join w2_job j on j.id=o.j join px32_queue v on v.k=o.j join px32_usage u on u.oid=o.id
            join px_choice c on c.k=v.k and c.oid=o.id join px_receipt r on r.pos=c.pos and r.k=v.k and r.oid=o.id
            where o.j=? and o.b=? and o.http=200 and o.seq=1 and o.hold=0 and r.sha=o.response_sha and u.amount=o.estimated""",(k,SM23)))
        must(len(rows)==1 and one(d,'select count(*)from w2_op where j=?',k)[0]==1,'SM23_COUNT')
        v=rows[0]
        must(tuple(v[:5])==(oid,s['req'],s['resp'],s['cost'],0) and hashbytes(zlib.decompress(v[5]))==s['req'] and hashbytes(zlib.decompress(v[6]))==s['resp'],'SM23_RECEIPT')
        old=one(d,'select * from px23_archive where k=?',k)
        if old:
            must(tuple(old[:5])==(k,*v[:4]) and digest(list(old[:6]))==old[6] and v[7]=='SETTLED' and v[10]=='DONE' and v[11]=='COMPLETED' and v[16]=='SETTLED' and v[9]==v[13] and state3(one(d,'select * from px32 where id=?',k)),'SM23_RESTART')
            continue
        must(len(batch)==len(paths) and tuple(v[7:17])==('QUARANTINED','WRITER_LENGTH',None,'QUARANTINED','QUARANTINED',0,v[19],None,'WRITER_LENGTH','QUARANTINED'),'SM23_PRIOR')
        must(not one(d,'select 1 from px3_snapshot where k=?',k) and not one(d,'select 1 from px32 where id=?',k),'SM23_EXISTING')
        r=json.loads(zlib.decompress(v[6]))
        must(json.loads(v[18])==r['usage'],'SM23_USAGE')
        body=validate23(x,t.build(k,None),r,dict(mem0_wave2=True,allow_explicit_null=w.core.null_writer_phase.bound(d,oid,s['req']),expected_instructions=None),t.c.tok)
        cp=digest([k,1,oid,s['resp'],body])
        record=[k,*v[:4],canonical(list(v[7:18]))]
        d.execute('insert into px23_archive values(?,?,?,?,?,?,?)',(*record,digest(record)))
        for stmt,args in [
          ("update w2_op set state='SETTLED',reason=null,cp_sha=? where id=?",(cp,oid)),
          ("update w2_job set state='COMPLETED',proof=?,seq=1,cp=? where id=?",(cp,body,k)),
          ("update px_receipt set processed='SETTLED' where pos=?",(v[17],)),
          ("update px32_usage set reason=null where oid=?",(oid,)),
          ("update px32_queue set state='DONE' where k=?",(k,))]:
            must(d.execute(stmt,args).rowcount==1,'SM23_AFFECTED')
        t.checkpoint(d,k,oid)
    must(one(d,'select count(*)from px23_archive')[0]==3,'SM23_ARCHIVE')

def allowed23(d,root):
    ns=namespace3(SM23,root)
    released=set(TERM24['questions'])|set(next(iter(SM_RESTORE24.values()))['questions'])
    done={q for q, in d.execute('select q from px3_target where b=? union select q from px24_failed where b=?',(SM23,SM23))}
    return (released & GRAPH3[root]['routes'].keys())-done

def approved24(b):
    path=V24/(b+'.pass24')
    if not path.exists():return False
    must(not path.is_symlink() and path.stat().st_uid==os.getuid() and path.stat().st_mode&0o022==0,'UNTRUSTED_NATIVE_TEST')
    a=json.loads(path.read_bytes())
    # Verified gate-only delta in confirm24.py. Full native tests started before gating.
    return a['group']==b and a['plan']==native24.j.PINS[b] and a['sha'] in (BASE24,'HASH_97da51778f') and a['paid']==a['sent']==0 and a['observations']==(96 if b.endswith('transmem')else 53) and a['readers']==1 and a['mock']>=a['observations']+1

def slot23_invalid(pin,b,ns,path,fin):
    return pin['ns']!=ns or pin['end']!=fin or pin['node'] not in path or pin['slot']!=digest([P3,b,ns,['pgmem',pin['node'],pin['phase'],1]])

def sealed30(d,b):
    return one(d,'''select 1 from px3_snapshot s join px32_queue v using(k) join px3_bind t using(k)
     join px_choice c using(k) join w2_op o on o.j=c.k and o.id=c.oid
     where v.b=? and v.state='DONE' and o.state='SETTLED' and o.http=200 and o.estimated is not null and o.hold=0
     and json_extract(t.meta,'$.root')=? and json_extract(t.meta,'$.tag[0]')=? and length(s.proof)=64 limit 1''',
     b,FRESH30[b][0],'window' if b==SM30 else 'evolution')

def virgin30(x):
    b=x['group'];r=x.get('root')
    if b not in FRESH30 or r not in FRESH30[b] or namespace3(b,r)!=x['ns'] or key3(x['ns'],x['tag'])!=x['op'] or (x['op'] in CORRECTIONS)!=(b=='kimi__amem201' and r in KREBUILD30):return False
    tag=x['tag'];h=GRAPH3[r]
    if x['role']=='reader':return tag==['reader',x.get('q')] and x['q'] in h['routes']
    if b in (AM30,'kimi__amem201'):return len(tag)==2 and tag[0] in ('construction','evolution') and tag[1] in h['nodes']
    return (len(tag)==2 and tag[0]=='window' and any(tag[1] in route3(h,r,q,True) for q in h['routes'])) or (len(tag)==3 and tag[0]=='search' and tag[1] in h['routes'])

def new30(d,x):
    b=x['group'];k=x['op']
    if not virgin30(x) or one(d,"select 1 from w2_job where id=?",k) or one(d,"select 1 from px_receipt where k=?",k):return False
    if one(d,"select 1 from ops where req_sha=?",x['sha']) or (one(d,"select 1 from w2_op where req_sha=?",x['sha']) and not peer30(d,x)):return False
    if one(d,"select 1 from px_launch l join w2_op o on o.j=l.k where l.ns=? and o.state in ('UNKNOWN','QUARANTINED')",x['ns']):return False
    if not sealed30(d,b):
        if x['root']!=FRESH30[b][0] or (b==SM30 and k!=SEED30):return False
    if b in (AM30,'kimi__amem201'):
        if one(d,"select 1 from w2_op where b=? and (state='UNKNOWN' or http=429) and settled>?",b,time.time()-300):return False
        if x['limit']!={'construction':1024,'evolution':4096,'reader':256}[x['tag'][0]]:return False
        if one(d,"select 1 from px21_amhold where b=? and root=?",b,x['root']):return False
    return True

def rebuilt30(d,x):
    if x['group']!='gpt__pgmem' or x['role']!='reader' or digest(x)!=PG30:return False
    k=x['op']
    if not one(d,"select 1 from px3_target where b=? and q=? and ns=? and k=? and hist=?",x['group'],x['q'],x['ns'],k,GRAPH3[x['root']]['routes'][x['q']][3]):return False
    if one(d,"select 1 from w2_op where req_sha=?",x['sha']) or one(d,"select 1 from px_receipt where k=?",k):return False
    if one(d,"select 1 from px_launch l join w2_op o on o.j=l.k where l.ns=? and (o.state!='SETTLED' or o.http!=200 or o.hold!=0)",x['ns']):return False
    return bool(one(d,"select 1 from px3_snapshot where k=? and ns=?",x['prev'],x['ns']))

def ds30wire(x,raw):
    assert x['group']==AM30 and virgin30(x) and hashbytes(raw)==x['sha']
    v=json.loads(raw)
    assert v.get('model')==w.v12.ds.MODEL and v.get('thinking')=={'type':'disabled'} and v.get('stream') is False
    assert v.get('max_tokens')==x['limit'] and v.pop('reasoning_effort')=='none'
    sent=canonical(v).encode()
    assert canonical(dict(json.loads(sent),reasoning_effort='none')).encode()==raw
    return sent

def am30proof(d,oid,x,raw):
    body=ds30wire(x,raw)
    item=one(d,'select r.body,o.metadata,r.actual from v30relay r join w2_op o on r.oid=o.id and r.op=o.j and r.original=o.req_sha where o.id=? and r.op=? and r.ns=? and r.original=?',oid,x['op'],x['ns'],x['sha'])
    if not item and one(d,"select 1 from sqlite_master where name='v30relation'"):
        item=one(d,'select r.body,o.metadata,r.actual from v30relation r join w2_op o on r.oid=o.id and r.op=o.j and r.original=o.req_sha where o.id=? and r.op=? and r.ns=? and r.original=?',oid,x['op'],x['ns'],x['sha'])
    must(item and item[1]==DS_AM30_TAG and item[2]==hashbytes(body) and zlib.decompress(item[0])==body,'AM30_RELAY')
    return body

def position30(x):
    if x['group'] not in (AM30,'kimi__amem201') or x['role']!='writer' or x['tag'][0]!='construction' or len(x['tag'])!=2:return False
    if not junction42.logical(sys.modules[__name__],x):return False
    r=x['root'];h=GRAPH3[r];ns=x['ns'];n=x['tag'][1]
    if n not in h['nodes'] or x['limit']!=1024:return False
    for q in h['routes']:
        path=route3(h,r,q,False)
        if n not in path:continue
        i=path.index(n)
        prev=digest([ns,'root']) if not i else key3(ns,['evolution' if i>1 else 'construction',path[i-1]])
        return x['prev']==prev
    return False

def peer30(d,x):
    # A content collision is admissible only for two proved native positions.
    if not position30(x):return False
    wait=False
    rows=d.execute('''select o.id,o.j,o.b,o.seq,o.http,o.state,o.hold,o.estimated,o.wire,m.meta,p.processed,p.sha,o.response_sha
    from w2_op o left join px3_bind m on m.k=o.j left join px_receipt p on p.oid=o.id and p.k=o.j
    where o.req_sha=?''',(x['sha'],)).fetchall()
    if not rows:return False
    for oid,j,b,seq,http,state,hold,amt,wire,meta,processed,sh,rh in rows:
        if not meta or j==x['op'] or b!=x['group'] or seq!=1:return False
        y=json.loads(meta)
        if y['op']!=j or y['group']!=b or y['sha']!=x['sha'] or not position30(y) or y['prev']==x['prev'] or y['tag']==x['tag']:return False
        if y['ns']==x['ns'] and y['root']!=x['root']:return False
        if hashbytes(zlib.decompress(wire))!=x['sha']:return False
        if state in ('SENT','RECEIVED'):wait=True;continue
        if (state,http,hold,processed)!=('SETTLED',200,0,'SETTLED') or amt is None or not sh or sh!=rh:return False
    return None if wait else True
