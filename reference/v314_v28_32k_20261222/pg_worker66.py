"""Review excerpts. Deployment globals, run records and entry points omitted."""

from pathlib import Path

import os,sys,contextlib,json,hashlib,logging,traceback,shutil

def syncfile(dst,data):
    tmp=dst.with_suffix('.tmp')
    with tmp.open('xb')as t:t.write(data);t.flush();os.fsync(t.fileno())
    os.rename(tmp,dst)
    fd=os.open(str(dst.parent),os.O_DIRECTORY)
    try:os.fsync(fd)
    finally:os.close(fd)

def send(x):
    out.write(canonical(x)+'\n');out.flush()

def receive():
    s=sys.stdin.readline()
    if not s:raise EOFError
    return json.loads(s)

def apply218(path,pointer,make,key,receipt,retry=None):
    # The production sender must independently verify actual model, request, usage, and accounting.
    m,pending=cold(path,pointer,make,key)
    task=envelope(key[3],pending,key)
    check(receipt['op']==task['op'] and receipt['request_sha']==task['request_sha'],'receipt link')
    check(receipt['state']=='SETTLED'and receipt['http']==200 and receipt['complete']is True and receipt['receipt_id'],'no settled response')
    check(receipt['sha']==sha(receipt['text'].encode()),'body mismatch')
    for k in ('amount_nano','input_tokens','output_tokens'):
        check(type(receipt[k])==int and receipt[k]>=0,'settlement')
    check(receipt['output_tokens']>0 and 0<visible_tok218.count(receipt['text'])<=task['output_cap'],'output over cap')
    try:answer=validate(pending,receipt['text'])
    except ValueError as exc:
        import pg211 as pg
        if str(exc) not in ('missing or extra judgment','invalid pair','judgment map mismatch'):raise
        answer=json.loads(receipt['text'],object_pairs_hook=pg.strictload)
        pg.jsonschema.Draft7Validator(pending.guided_json).validate(answer)
        if pending.expected_judgment_count<=0 or type(answer.get("judgments")) is not list:raise
        # run_experiment.py:507-511. Use the observed, nonempty judgments unchanged.
        # No missing values constructed; no additional model generations.
        receipt['_native64']=[pending.expected_judgment_count,len(answer['judgments']),str(exc)]
    import dataclasses,pg211 as pg
    ip,ot=receipt['input_tokens'],receipt['output_tokens']
    if retry:
        assert pending.expected_judgment_count>0 and retry['n'] in (1,2,3) and retry['hash']==digest(pending.user_prompt)
        ip+=retry['it'];ot+=retry['ot']
    if pending.expected_judgment_count>0:
        hint=f"\nPrevious attempt returned empty judgments; you MUST output exactly {pending.expected_judgment_count} judgments."
        count=retry['n'] if retry else 0
        if count:
            check(pending.user_prompt.endswith(hint),'retry wire')
            pending=dataclasses.replace(pending,user_prompt=pending.user_prompt[:-len(hint)])
            check(digest(pending.user_prompt)==retry['original'],'original prompt')
        if answer['judgments']==[]:
            check(pg.native.cfg.JUDGMENT_RETRY==3,'frozen retry budget')
            if count<pg.native.cfg.JUDGMENT_RETRY:
                cp=dataclasses.replace(pending,user_prompt=pending.user_prompt+hint)
                receipt['_retry64']=dict(n=count+1,it=ip,ot=ot,hash=digest(cp.user_prompt),original=digest(pending.user_prompt))
                return m,cp
            receipt['_fallback64']='IRRELEVANT'
            m.accumulate_internal_usage(ip,ot,pending.log_dir)
            m.apply_irrelevant_fallback(pending)
        else:m.accumulate_internal_usage(ip,ot,pending.log_dir)
    else:m.accumulate_internal_usage(ip,ot,pending.log_dir)
    nxt=m.apply_pending_call(pending,answer)
    return m,nxt

def execute(a):
    p=a['panel'];q=a['qid'];root=a['root'];h=graph[root]
    binding=auth['groups'][p+'__pgmem']
    ns=digest(['V19.next','32k',binding['panel'],'PGMem',h['persona'],h['context'],root])
    hist=a['history']
    check(h['routes'][q][2:]==[len(hist),digest(hist)]and a['ns']==ns,'scope')
    work=base/ns
    work.mkdir(exist_ok=True,mode=0o700)
    path=work
    plan=getplan(p)
    series=turns(hist)
    prior=ns;route=[]
    for i,t in enumerate(series):
        node=digest([prior,ns,i,digest(t)])
        make_plan_cursor(p,plan,ns,node,t,prior,i)
        route.append(node);prior=node
    fin=digest([prior,'finalize-copy'])
    check(plan['readers'][q]==[ns,prior,fin,digest([prior,'query-copy',q])],'cutoff')
    def fresh():return factory(emb,real_nlp)
    def seal(m,key,pending):
        f=work/(digest(key)+'.ptr')
        if f.exists():
            ptr=json.loads(f.read_bytes())
            check(store_id(m)==ptr['graph_sha'],'snapshot drift')
        else:
            ptr=hold(m,path,key,pending)
            syncfile(f,canonical(ptr).encode())
        back,c=cold(work,ptr,fresh,key)
        check((pending is None)==(c is None),'pending')
        if pending:
            from pg211 import writer
            check(c.call_type==pending.call_type and writer(p,c)==writer(p,pending),'reconstruction')
        return ptr,back
    saved_ids={}
    def chain(m,phase,c):
        nonlocal last
        n=0;retry=None
        rows=a.get('resume',{}).get(node+phase,[])
        for i,r in enumerate(rows,1):
            x=r['x'];saved=r['saved'];op=x['tag'][-1]
            check(c is not None and x['ns']==ns and x['model']==p and x['root']==root and x['prev']==last and
                  x['tag']==['pgmem',node,phase,i,op] and i==n+1,'anchor order')
            ptr=json.loads((work/(op+'.ptr')).read_bytes())
            key=ptr['key']
            check(key==identity(p,ns,node,ptr['graph_sha'],phase,i,c.call_type) and digest(key)==op and digest(ptr)==x['state'],'anchor proof')
            check(envelope(p,c,key)['request_sha']==x['sha'],'recreated wire')
            m,c=cold(work,ptr,fresh,key)
            check(c is not None and key[-1]==c.call_type and envelope(p,c,key)['request_sha']==x['sha'],'original wire')
            if not saved:
                check(i==len(rows),'incomplete chain')
                break
            post=saved['after']
            postkey=identity(p,ns,node,post['graph_sha'],phase,i,'sealed-'+key[-1])
            check(saved['job']==x['op'] and saved['binding']==x['sha'] and saved['receipt']==r['receipt'] and
                  saved['prior']==ptr['proof'] and postkey==post['key']==saved['key'],'saved proof')
            check(json.loads((work/(digest(postkey)+'.ptr')).read_bytes())==post,'post link')
            m,c=cold(work,post,fresh,postkey)
            send(dict(kind='resume217',prev=last,node=node,job=x['op'],sha=digest(saved)))
            check(receive()==dict(resumed=x['op']),'anchor ack')
            retry=saved.get('v28_retry');last=x['op'];n=i
            if 'v28_native_judgment' in saved:saved_ids[last]=set(m._graph._nodes)
        while c is not None:
            n+=1;check(n<12,'unexpected cycle')
            key=identity(p,ns,node,store_id(m),phase,n,c.call_type)
            ptr,_=seal(m,key,c)
            task=envelope(p,c,key)
            audit=None
            if last in saved_ids and saved_ids[last] and set(m._graph._nodes)-saved_ids[last]:
                import iso65
                audit=iso65.check_new(m,saved_ids[last],c)
            send(dict(kind='writer',node=node,idx=n,task=task,prior=ptr,prev=last,iso=audit))
            result=receive()
            check(result['op']==task['op'] and result['prev']==last,'operation')
            m,c=apply218(work,ptr,fresh,key,result,retry)
            retry=result.get('_retry64')
            last=result['job']
            nextkey=identity(p,ns,node,store_id(m),phase,n,'sealed-'+key[-1])
            post,m=seal(m,nextkey,c)
            evidence=dict(key=nextkey,after=post,prior=ptr['proof'],binding=task['request_sha'],
                          receipt=result['response_sha'],job=last)
            if retry:evidence['v28_retry']=retry
            if result.get('_fallback64'):evidence['v28_fallback']=result['_fallback64']
            if '_native64' in result:
                evidence['v28_native_judgment']=result['_native64']
            if '_native64' in result:saved_ids[last]=set(m._graph._nodes)
            send(dict(kind='commit',proof=evidence))
            check(receive()==dict(committed=digest(evidence)),'bad ack')
        return m
    def advance(m,node,stage,advance_call):
        nonlocal last
        # Immutable turn/finalization pointer. A different cutoff can only walk its exact plan.
        parent=last;state=store_id(m);fn=work/(digest([node,stage])+'.done')
        if fn.exists():
            v=json.loads(fn.read_bytes())
            check([ns,node,parent,state,stage]==v['bind'],'previous branch')
            m,c=cold(work,v['image'],fresh,v['image']['key'])
            check(c is None,'partial')
            send(dict(kind='restore',data=v))
            check(receive()==dict(restored=digest(v)),'restore')
            last=v['last']
            return m
        m=advance_call(m)
        k=identity(p,ns,node,store_id(m),stage,1,'snapshot')
        ptr,m=seal(m,k,None)
        v=dict(bind=[ns,node,parent,state,stage],last=last,image=ptr)
        send(dict(kind='boundary',data=v))
        check(receive()==dict(saved=digest(v)),'boundary')
        syncfile(fn,canonical(v).encode())
        return m
    last=digest([ns,'root']);m=fresh()
    for node,t in zip(route,series):
        m=advance(m,node,'post',lambda g:turn_step(g,t,0,chain))
    node=fin
    m=advance(m,node,'finalize',lambda g:finish_copy(g,0,chain))
    before=store_id(m)
    prepared=m.prepare_qa(a['question'],a['options'].splitlines())
    body=prepared.retrieval_result.serialized
    check(isinstance(body,str),'reader input')
    send(dict(kind='reader',q=q,node=fin,prev=last,state=before,body=body))
