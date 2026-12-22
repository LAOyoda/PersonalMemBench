"""Review excerpts. Deployment globals, run records and entry points omitted."""

from pathlib import Path

import json,sqlite3,zlib,collections

from protocol import canonical,digest,hashbytes,must,native

from pmbench.memory import text

import wave2_live as w

def turns(history):
 stack=[]
 for item in history:
  role=item['role'].strip().lower();text=item['content'].strip()
  if not text or role=='system':continue
  if stack and stack[-1][0]==role:stack[-1][1]+='\n\n'+text
  else:stack.append([role,text])
 out=[];i=0
 while i<len(stack):
  role,text=stack[i];i+=1
  if role=='user':
   if i==len(stack) or stack[i][0]!='assistant':continue
   text+='\n\nAssistant:\n'+stack[i][1];i+=1
  out.append(role.capitalize()+':\n'+text)
 return out

class Plans:
    def __init__(self,corpus,path):
        must(path.is_file() and not path.is_symlink(),'PACK_FILE')
        buf=path.read_bytes()
        must(hashbytes(buf)==PIN,'PACK_HASH')
        package=json.loads(zlib.decompress(buf))
        self.c=corpus;self.nodes={};self.children=collections.defaultdict(list)
        self.readers=package['meta'];self.entry=[]
        must(package['enabled'] is False and set(package['ops'])=={p+'__'+m for p,m in GROUPS},'SCOPE')
        for p,m in GROUPS:
            b=p+'__'+m
            seen=set();trees=set();ends=set()
            for x in package['ops'][b]:
                k=x['op'];ns=x['ns'];prev=x['prev'];root=digest([ns,'root'])
                must(k not in self.nodes and x['enabled'] is False and (p,m,b)==(x['model'],x['method'],x['group']),'NODE')
                must(ns==digest([SCOPE,'32k',p,m,x['persona'],x['ctx']]),'DOMAIN')
                trees.add(ns)
                if prev==root:
                    must(m==RF or x.get('start')==0,'ROOT');self.entry.append(k)
                else:
                    parent=self.nodes[prev]
                    must(parent['role']=='writer' and parent['ns']==ns and parent['end']==x.get('start',x['end']),'EDGE')
                    self.children[prev].append(k)
                if x['role']=='writer':
                    must(m!=RF and x['save']==1024 and x['limit']==4096 and 0<=x['start']<x['end'],'WRITE')
                    must(k==digest([ns,'writer',prev,x['start'],x['end'],x['batch_sha']]),'NODE_SHA')
                    must(x['step']==(1 if prev==root else self.nodes[prev]['step']+1),'DEPTH')
                else:
                    q=x['q'];item=corpus.questions[q]
                    must(x['role']=='reader' and q not in seen and x['limit']==256 and x['memory']==1024,'TARGET')
                    must(str(item.persona_id)==str(x['persona']) and item.shared_context_id==x['ctx'] and digest(item.public())==x['public_sha'],'BINDING')
                    must(x['history']==corpus.meta[q]['visible_history_sha256'] and k==digest([ns,'reader',q,prev,x['history'],x['public_sha']]) and k in self.readers,'CUTOFF')
                    if m==RH:must(x['summary']==x['retrieval']==512 and not x['borrow'] and x['order']=='summary_first','SPLIT')
                    seen.add(q);ends.add((ns,x['end']))
                self.nodes[k]=x
            must(seen==set(corpus.questions) and (len(trees),len(ends))==(37,222),'COVERAGE')
        must(len(self.nodes)==21654 and len(self.readers)==3534,'TOTAL')

    def production_candidates(self):
        # No inherited per-question grant can authorize this protocol.
        return ()

    def check_graph(self):
        checked=set()
        for k,x in self.nodes.items():
            if x['role']!='reader':continue
            c=self.c;q=x['q'];hist=c.contexts[x['ctx']][:c.questions[q].end_index]
            must(len(hist)==x['end'] and digest(hist)==x['history'],'FUTURE')
            if x['method']==RF:continue
            cur=x['prev'];root=digest([x['ns'],'root'])
            for ev in reversed(c.events((x['model'],x['method'],q))):
                u=self.nodes[cur]
                must(u['batch_sha']==digest(ev) and hist[u['start']:u['end']]==list(ev),'EVENT')
                checked.add(cur);cur=u['prev']
            must(cur==root,'MISSING_HISTORY')
        must(len(checked)==18120,'ORPHAN')

    def build(self,k,previous):
        x=self.nodes[k];p=x['model'];m=x['method'];role=x['role'];c=self.c
        h=c.contexts[x['ctx']]
        if x['prev']==digest([x['ns'],'root']):must(previous=='','ROOT_STATE')
        else:must(previous.strip() and c.tok.count(previous)<=1024,'PRIOR')
        if role=='writer':
            batch=h[x['start']:x['end']]
            must(digest(batch)==x['batch_sha'],'OBSERVATION')
            req=native.summary_request(previous,batch)
            wire=c.wire((p,m,None),req)
        else:
            q=x['q'];key=(p,m,q);r=self.readers[k]
            if m==RF:
                docs=turns(h[:x['end']]);ids=r['ids']
                must(digest(ids)==x['rank_sha'] and len(ids)==len(set(ids))==x['hits'] and all(0<=i<len(docs)for i in ids),'RF_RANK')
                wire,t=c.reader(key,[docs[i] for i in ids],x['history'])
                must(digest(wire)==x['wire_sha'],'RF_WIRE')
            elif m==RH:
                docs=[text(batch) for batch in c.events(key)];chunks=[]
                for i,start,end in r['spans']:
                    must(0<=i<len(docs) and 0<=start<end<=len(docs[i]),'SPAN')
                    chunks.append(docs[i][start:end])
                must(digest(chunks)==r['rank'],'RANK')
                wire,t=w.rh_pack(c,key,previous,chunks)
            else:wire,t=c.reader(key,[previous],x['history'])
            must(max(t['memory_section_tokens'],t['memory_section_tokens_in_message'])<=1024,'READER_BUDGET')
        if p=='deepseek':wire=w.v12.ds.wire_for(wire['input'],role)
        must(wire.get('max_tokens',wire.get('max_output_tokens'))==x['limit'] and not wire['stream'],'PARAM')
        return wire

class Journal:
    def __init__(self,plans,db):
        must(db.execute('pragma database_list').fetchall()==[(0,'main','')],'MOCK_DB_ONLY')
        self.plans=plans;self.db=db
        db.execute('create table if not exists cp(k primary key, ns, role, parent, req, response unique, body, proof, target unique)')
        db.execute('create table if not exists pending(k primary key, req, parent, state)')
    def parent(self,x):
        prev=x['prev']
        if prev==digest([x['ns'],'root']):return '',prev
        row=self.db.execute('select ns,role,parent,req,response,body,proof from cp where k=?',(prev,)).fetchone()
        must(row and row[0]==x['ns'] and row[1]=='writer' and row[-1]==digest([PIN,prev,*row[:-1]]),'INVALID_PARENT')
        return row[-2],row[-1]
    def prepare(self,k):
        x=self.plans.nodes[k];prev,proof=self.parent(x)
        must(not self.db.execute('select 1 from cp where k=?',(k,)).fetchone(),'ALREADY_COMMITTED')
        wire=self.plans.build(k,prev)
        self.db.execute('insert into pending values(?,?,?,?)',(k,digest(wire),proof,'DRY'))
        return wire
    def commit(self,k,request_sha,receipt_sha,value):
        x=self.plans.nodes[k];_,proof=self.parent(x)
        must(self.db.execute('select req,parent,state from pending where k=?',(k,)).fetchone()==(request_sha,proof,'DRY'),'UNBOUND')
        must(value.strip() and receipt_sha==digest(['offline',k,request_sha,value]),'DRY_RESPONSE')
        target=None
        if x['role']=='writer':
            must(self.plans.c.tok.count(value)<=x['limit'],'WRITER_LENGTH')
            value=self.plans.c.tok.prefix(value,x['save'])
        else:
            must(self.plans.c.tok.count(value)<=x['limit'],'READER_LENGTH')
            target=digest([x['group'],x['q']])
        args=(k,x['ns'],x['role'],proof,request_sha,receipt_sha,value)
        self.db.execute('insert into cp values(?,?,?,?,?,?,?,?,?)',(*args,digest([PIN,*args]),target))
        self.db.execute('delete from pending where k=?',(k,))
