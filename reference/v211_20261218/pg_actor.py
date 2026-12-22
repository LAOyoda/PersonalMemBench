"""Review excerpts. Deployment globals, run records and entry points omitted."""

from pg211 import native,digest,check,writer,validate,auth,plan_fps,canonical,sha

from pathlib import Path

import json

def store_id(graph):
    # Keep ordered lists, but source ID sets are semantically unordered.
    return digest([native.encode(vars(graph._graph)),native.updater_state(graph),native.encode(vars(graph._context_cache)),
        graph._global_turn,graph._current_conv_id,graph._current_turn_id])

def identity(panel,namespace,node,parent_hash,phase,ordinal,kind):
    check(phase in ('pre','post','finalize','reader') and type(ordinal)==int and ordinal>0,'identity')
    return ['v211-pg-offline',native.code,plan_fps[panel],panel,'PGMem',namespace,node,parent_hash,phase,ordinal,kind]

def hold(m,path,key,call):
    op=digest(key);root=path/op
    check(not root.exists() and not root.with_name(root.name+'.pending').exists(),'use existing seal')
    # Native serialization re-derives _evid_in from _evid_out and loses insertion order.
    # Persist order next to updater and call in the same sealed folder, and require edge equality.
    inbound=m._graph._evid_in
    h=native.seal(m,root,key,(call,inbound))
    return dict(key=key,proof=h,graph_sha=store_id(m),incoming_sha=digest(native.encode(inbound)))

def cold(path,pointer,make,key):
    check(pointer['key']==key,'namespace or stage drift')
    restored,(pending,saved)=native.resume(path/digest(key),key,pointer['proof'],make)
    check(digest(native.encode(saved))==pointer['incoming_sha'],'incoming digest')
    check(restored._graph._evid_in==saved,'incoming edge drift')
    restored._graph._evid_in=saved
    check(store_id(restored)==pointer['graph_sha'],'snapshot content drift')
    return restored,pending

def envelope(p,call,key):
    check(key[3]==p and key[-1]==call.call_type,'method identity')
    req=writer(p,call)
    return dict(op=digest(key),panel=p,group=p+'__pgmem',stage=call.call_type,body=req,request_sha=digest(req),output_cap=call.max_tokens,phase=key[-3])

def apply(path,pointer,make,key,receipt):
    # The production sender must independently verify actual model, request, usage, and accounting.
    m,pending=cold(path,pointer,make,key)
    task=envelope(key[3],pending,key)
    check(receipt['op']==task['op'] and receipt['request_sha']==task['request_sha'],'receipt link')
    check(receipt['state']=='SETTLED'and receipt['http']==200 and receipt['complete']is True and receipt['receipt_id'],'no settled response')
    check(receipt['sha']==sha(receipt['text'].encode()),'body mismatch')
    for k in ('amount_nano','input_tokens','output_tokens'):
        check(type(receipt[k])==int and receipt[k]>=0,'settlement')
    check(receipt['output_tokens']<=task['output_cap'],'output over cap')
    answer=validate(pending,receipt['text'])
    m.accumulate_internal_usage(receipt['input_tokens'],receipt['output_tokens'],pending.log_dir)
    nxt=m.apply_pending_call(pending,answer)
    return m,nxt

def make_plan_cursor(panel,plan,ns,node,turn,prior,at):
    check(plan['group']==panel+'__pgmem' and plan['events'][node]==[prior,ns,at,digest(turn)]and node==digest(plan['events'][node]),'wrong history')

def turn_step(m,turn,session,call_chain):
    user,assistant,block,ix=turn
    m=call_chain(m,'pre',m.prepare_pre_turn_call(block,ix,session))
    m.process_turn_core(user,assistant,block,ix,session)
    m=call_chain(m,'post',m.prepare_post_turn_call(session))
    m.advance_turn()
    return m

def finish_copy(m,session,call_chain):
    return call_chain(m,'finalize',m.prepare_finalize_call(session))
