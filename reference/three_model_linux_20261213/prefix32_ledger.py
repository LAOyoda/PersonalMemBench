"""Review excerpts. Deployment globals, run records and entry points omitted."""

import json,sqlite3,zlib

from protocol import must,hashbytes,digest,canonical,parse_prediction

from prefix32 import Plans,PIN

class Queue(Plans):
    version='prefix32-19.2'
    def __init__(self,g,path):
        super().__init__(g.c,path)
        self.phase=digest([self.version,PIN])
    def jobs(self,db):
        # No pre-existing scope can authorize this phase.
        return self.production_candidates()
    def install_test(self,db):
        must([tuple(x) for x in db.execute('pragma database_list')]==[(0,'main','')],'MEMORY_ONLY')
        db.execute('create table px32(id primary key,phase,ns,role,prior,body,receipt unique,proof,answer_key unique)')
    def parent_state(self,db,x):
        key=x['prev']
        if key==digest([x['ns'],'root']):return '',digest([self.phase,key])
        row=db.execute('select * from px32 where id=?',(key,)).fetchone()
        must(row and tuple(row[1:4])==(self.phase,x['ns'],'writer') and row[8] is None,'MISSING_SNAPSHOT')
        must(row[7]==digest(list(row[:7])) and row[5].strip() and self.c.tok.count(row[5])<=1024,'SNAPSHOT_DRIFT')
        return row[5],row[7]
    def prepare(self,db,key):
        x=self.nodes[key]
        must(not db.execute('select 1 from px32 where id=?',(key,)).fetchone(),'ALREADY_COMMITTED')
        prior,proof=self.parent_state(db,x)
        return self.build(key,prior),digest([self.phase,key,proof])
    def checkpoint(self,db,key,oid):
        # Called only in the same transaction as a validated W2 terminal receipt.
        must(db.in_transaction,'TRANSACTION')
        x=self.nodes[key]
        wire,pre=self.prepare(db,key)
        row=db.execute("""select o.pre,o.req_sha,o.response_sha,o.cp_sha,o.raw,o.wire,j.cp,o.provider,o.seq
          from w2_op o join w2_job j on o.j=j.id where o.id=? and j.id=? and j.p=? and j.b=? and j.q=?
          and o.p=j.p and o.b=j.b and o.role=? and o.seq in (1,2) and j.seq=o.seq
          and o.state='SETTLED' and o.hold=0 and o.http=200 and o.estimated is not null and j.proof=o.cp_sha""",
          (oid,key,x['model'],x['group'],x.get('q',key),x['role'])).fetchone()
        must(row and row[0]==pre and row[1]==digest(wire)==hashbytes(zlib.decompress(row[5])),'OP_BIND')
        raw=zlib.decompress(row[4]);r=json.loads(raw)
        must(hashbytes(raw)==row[2] and row[7] and r['id']==row[7] and row[3]==digest([key,row[8],oid,row[2],row[6]]),'RECEIPT_PROOF')
        must(r.get('model') in ({wire['model'],'deepseek-v4-pro-0813'} if x['model']=='deepseek' else {wire['model']}) and r.get('usage') and not r.get('error'),'RECEIPT')
        import wave2_live as w
        must(w.provider_id(r) and not w.envelope_fault(r),'ENVELOPE')
        if x['model']=='deepseek':
            w.ds_visible163(x['role'],zlib.decompress(row[5]),raw,200,row[1],row[2],self.c.tok)
            body=r['choices'][0]['message']['content']
        else:
            options={}
            if x['model']=='gpt':
                if x['role']=='writer':
                    must(hashbytes(wire['input'][0]['content'].encode())==w.core.writer_instructions.SYSTEM,'WRITER_SYSTEM')
                    options=dict(allow_explicit_null=w.core.null_writer_phase.bound(db,oid,row[1]),expected_instructions=w.core.writer_instructions.FULL)
                else:options=dict(allow_explicit_null=w.core.null_writer_phase.bound(db,oid,row[1]))
            body=w.core.check_response(x['model'],x['role'],r,x['limit'],tokenizer=self.c.tok,**options)
        must(body.strip(),'EMPTY')
        ans=None
        if x['role']=='writer':
            value=self.c.tok.prefix(body,1024)
            must(not db.execute('select 1 from w2_answer where j=?',(key,)).fetchone(),'ANSWER_WRITE')
        else:
            value=body
            must(db.execute('select 1 from w2_answer where j=? and oid=? and proof=? and answer=?',(key,oid,row[3],value)).fetchone(),'ANSWER')
            ans=digest([self.phase,x['group'],x['q']])
        must(row[6]==value,'CONTENT')
        record=[key,self.phase,x['ns'],x['role'],pre,value,row[2]]
        db.execute('insert into px32 values(?,?,?,?,?,?,?,?,?)',(*record,digest(record),ans))
        return digest(record)
