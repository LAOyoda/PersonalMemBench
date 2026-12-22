"""Review excerpts. Deployment globals, run records and entry points omitted."""

import json,zlib,time

from protocol import canonical,digest,hashbytes,must,parse_prediction

from ds_visible_v1 import rule as visible

from response_validation_v2 import provider_id,envelope_fault

from shared_wave import receipt_detail

import deepseek_chat as chat

def validate(a,j,v,w,u,tok):
    must(a['p']=='deepseek' and j['p']=='deepseek' and a['b']==j['b']=='ds' and a['role']=='reader'
         and j['n']==0 and a['seq']==1 and j['id']==a['j']==digest(['pmb-wave2-20261216','ds',j['q']])
         and a['id']==digest(['pmb-wave2-20261216',a['j'],1]) and a['pre']==digest([PIN,a['j'],a['req_sha']]),'W2_0813_SCOPE')
    must(chat.MODEL==SOURCE and w['model']==SOURCE and w==chat.request(w['messages'],256)
         and digest(w)==a['req_sha'] and v.get('model') in (SOURCE,RETURNED),'W2_0813_MODEL')
    # The route and returned model were separately checked above. Only the old
    # structural checker gets an ephemeral projection. Never modify receipt data.
    return visible.check(dict(v,model=SOURCE),'reader',w,u,parse_prediction,tok)

def recheck(d,c,first_wire):
    must(d.execute('select pin from w2_grant').fetchone()[0]==PIN,'W2_PIN')
    a=d.execute('select * from w2_op where id=?',(OID,)).fetchone()
    j=d.execute('select * from w2_job where id=?',(a['j'],)).fetchone()
    must(j['q']==Q and a['http']==200 and a['hold']==0 and a['estimated']==3094200
         and a['actual'] is None and a['req_sha']==REQ and a['response_sha']==RESP,'W2_FIRST')
    body=zlib.decompress(a['wire']);raw=zlib.decompress(a['raw'])
    must(hashbytes(body)==REQ and hashbytes(raw)==RESP and first_wire==body,'W2_FIRST_BYTES')
    v=json.loads(raw);w=json.loads(body)
    must(not envelope_fault(v) and provider_id(v)==a['provider'] and a['provider']
         and not d.execute("select 1 from ops where provider=?",(a['provider'],)).fetchone()
         and not d.execute("select 1 from w2_op where provider=? and id!=?",(a['provider'],OID)).fetchone(),'W2_PROVIDER')
    u=chat.usage(v)
    must(chat.cost(u)==a['estimated']<=a['liquid']<=a['reserve'] and u['output_tokens']<=32768
         and u['input_tokens']+u['output_tokens']<=len(body)+256+32768,'W2_COST')
    meta=receipt_detail(a['raw'],a['wire'],'hybrid_rag',c.questions[Q].public(),c.tok)
    must(json.loads(meta)==json.loads(a['metadata']) and json.loads(meta)['section_v4']<=1024,'W2_SECTION')
    text=validate(a,j,v,w,u,c.tok)
    proof=digest([a['j'],1,OID,RESP,text])
    return a,j,text,proof

def accept(d,c,first_wire):
    must(d.in_transaction,'TX')
    a,j,text,proof=recheck(d,c,first_wire)
    if a['state']=='SETTLED':
        must(j['state']=='COMPLETED' and j['proof']==proof==a['cp_sha'] and j['cp']==text and
             d.execute('select 1 from w2_answer where j=? and oid=? and proof=? and answer=?',(a['j'],OID,proof,text)).fetchone(),'W2_RECHECK')
        return False
    must(a['state']==j['state']=='QUARANTINED' and j['seq']==0 and j['proof']==a['pre'] and a['reason']==REASON
         and a['cp_sha'] is None and d.execute("select count(*) from w2_op where b='ds'").fetchone()[0]==1
         and d.execute("select count(*) from w2_job where b='ds' and state='PENDING'").fetchone()[0]==588,'W2_BOUNDARY')
    must(d.execute("select pause from w2_lane where b='ds'").fetchone()[0]==REASON,'W2_OTHER_HOLD')
    d.execute('insert into w2_event values(?,?,?)',(time.time(),'ds',canonical(dict(rule=RULE,oid=OID,original_state=a['state'],
        original_reason=a['reason'],req_sha=REQ,response_sha=RESP,requested=SOURCE,returned=RETURNED,
        cost_nano=a['estimated'],provider=a['provider'],source='user-confirmed returned ID; upstream equivalence not proven'))))
    d.execute('insert into w2_answer values(?,?,?,?,?)',(a['j'],OID,proof,parse_prediction(text),text))
    must(d.execute("update w2_op set state='SETTLED',reason=null,cp_sha=? where id=? and state='QUARANTINED' and reason=?",(proof,OID,REASON)).rowcount==1,'CAS_OP')
    must(d.execute("update w2_job set state='COMPLETED',seq=1,proof=?,cp=? where id=? and state='QUARANTINED' and seq=0",(proof,text,a['j'])).rowcount==1,'CAS_JOB')
    # Keep dispatch closed until the matching validator is resident.
    must(d.execute("update w2_lane set pause='DS0813_AWAIT_LOADED_POLICY' where b='ds' and pause=?",(REASON,)).rowcount==1,'CAS_LANE')
    return True
