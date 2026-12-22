"""Review excerpts. Deployment globals, run records and entry points omitted."""

import sys,os,json,hashlib,types,asyncio,traceback,contextlib,shutil,ast,uuid

from pathlib import Path

def encoded(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)

def sha(x):return hashlib.sha256(encoded(x).encode()).hexdigest()

class Halt(BaseException):pass

class Format(BaseException):pass

def emit(data):
    channel.write(encoded(data)+'\n');channel.flush()

def receive():
    msg=sys.stdin.readline()
    if not msg:raise Halt()
    return json.loads(msg)

def ask(op,msg,t,turn,cap=None):
    global i,where
    i+=1;where=op
    emit(dict(logs=completed,seq=i,op=op,messages=msg,temp=t,turn=turn,store=state,cap=cap))
    x=receive()
    if x['seq']!=i:raise Halt()
    return x['text']

def finish(chunks):
    emit(dict(logs=completed,op='reader',seq=i+1,chunks=chunks,store=state,temp=0,turn=len(data['events'])))

def amem():
    global state,where
    from pmbench.common import read
    from pmbench.native import native_factory
    cfg=read(P/'experiments/personamem_v1/config/experiment.json')
    cfg['memory']['model']=cfg['reader']['model']=data['model']
    seen=set()
    def complete(op,r):
        if op in seen or r['model']!=data['model'] or r['temperature']!=0 or r['max_tokens']!=1024 or r['response_format']!={'type':'json_object'} or r['top_p']!=1 or r['stream'] or r['thinking']!={'type':'disabled'}:raise Halt()
        # Old adapter builds a uniform local template. Bind budget before yielding to the gateway.
        seen.add(op)
        cap={'construction':1024,'evolution':4096}[op.split('/')[-2]]
        r=dict(r,max_tokens=cap)
        s=ask(op,r['messages'],r['temperature'],turn,r['max_tokens'])
        return {'content':s}
    sync=asyncio.run
    ns='pmv1_'+data['ns'][:40]
    a=native_factory(Path.cwd(),cfg,complete)(ns,'amem')
    try:
        n=data.get('restored',0)
        if n:
            state=data['image']
            if n!=state['max_observation_index'] or n>len(data['events']):raise Halt()
            a.adapter.restore_state(state)
            # Restore native serialized context verbatim, before checking the full state SHA.
            for uid,prior in state['backend_state']['notes'].items():
                obj=a.adapter.backend.system.memories[uid]
                if prior['context'] in ('',None) and obj.context=='General':obj.context=prior['context']
            a.index=a.ready=n
            if sha(a.adapter.export_state())!=sha(state):raise Halt()
        # The controller still constructs the original message pair. Only parse errors reach the native fallback.
        controller=a.controller
        original=controller.get_completion
        class NativeFallback(Exception):pass
        def raw_callback(op,payload,input_hash,parser):
            kind=op.split('/')[-2]
            r=dict(payload,model=cfg['memory']['model'])
            text=complete(op,r)['content']
            def unique(pairs):
                if len(dict(pairs))!=len(pairs):raise ValueError()
                return dict(pairs)
            try:
                v=json.loads(text,object_pairs_hook=unique)
                if type(v)!=dict:raise ValueError()
                extra=v.get('type')=='json_object'
                if extra:v.pop('type')
                defaulted=False
                if kind=='construction' and set(v)<=set(('keywords','context','tags')):
                    defaulted=len(v)<3
                    # Mirrors upstream MemorySystem.add_note's three .get defaults.
                    for field,fallback in [('keywords',[]),('context','General'),('tags',[])]:
                        if field not in v:v[field]=fallback
                if not v:raise ValueError()
                parser(encoded(v))
                if kind=='evolution' and v['should_evolve'] and not all(x in ('strengthen','update_neighbor')for x in v['actions']):raise ValueError()
            except (ValueError,TypeError,KeyError,AssertionError,IndexError,RuntimeError):
                audit[op]='DEFAULT_METADATA' if kind=='construction' else 'KEEP_UNEVOLVED'
                raise NativeFallback()
            audit[op]=('EXTRA_FORMAT_AND_FIELD_DEFAULTS' if extra else 'NATIVE_FIELD_DEFAULTS') if defaulted else 'EXTRA_FORMAT_ONLY' if extra else 'NATIVE_OK'
            return (encoded(v) if (extra or defaulted) else text),False
        controller.complete=raw_callback
        def checked(prompt,response_format=None,**kw):
            if response_format not in formats.values():raise Halt()
            count=controller.terminal_failures
            try:return original(prompt,response_format=response_format,**kw)
            except NativeFallback:
                controller.terminal_failures=count
                raise ValueError('native format fallback')
        controller.get_completion=checked
        for turn,msg in enumerate(data['events'][n:],n+1):
            audit.clear()
            before=json.loads(encoded(a.adapter.export_state()))['backend_state']['notes']
            where='observe'
            try:
                ticket=sync(a.observe(msg,turn))
                sync(a.await_ready(ticket))
            except Exception as e:
                if a.controller.terminal_failures:raise Format() from e
                raise
            state=json.loads(encoded(a.adapter.export_state()))
            st=state['backend_state'];notes=st['notes']
            if len(notes)!=turn or set(notes)!=set(st['collection']['ids']) or len(set(notes)-set(before))!=1:raise Halt()
            note=notes[next(iter(set(notes)-set(before)))]
            if not note['content'] or len(audit)!=(1 if turn==1 else 2):raise Halt()
            if 'KEEP_UNEVOLVED' in audit.values():
                if any(notes[k]!=v for k,v in before.items()) or note['links']:raise Halt()
            completed.clear();completed.update(audit)
            if 'DEFAULT_METADATA' in audit.values() and (note['context']!='General' or note['keywords']):raise Halt()
        chunks=sync(a.retrieve(data['query']))
        finish(chunks)
    finally:sync(a.close())
