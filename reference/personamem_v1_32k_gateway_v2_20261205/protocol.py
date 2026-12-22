"""Review excerpts. Deployment globals, run records and entry points omitted."""

import csv

import hashlib

import json

import sys

from pathlib import Path

from collections import Counter

from rolling_summary_gateway import native, local_result, canonical, digest, file_hash, validate_reader

from pmbench.memory import BaselineMemory, DenseRag

from pmbench.scoring import parse_prediction, official_score, gold_sidecar

def must(ok, msg):
    if not ok: raise ValueError(msg)

def hashbytes(b): return hashlib.sha256(b).hexdigest()

def read(p): return json.loads(p.read_bytes())

def sha_text(s): return hashbytes(s.encode())

def offline():
    def guard(event,args):
        if event in ('socket.connect','socket.getaddrinfo','socket.sendto','socket.sendmsg'):
            raise RuntimeError('offline acceptance: network disabled')
    sys.addaudithook(guard)

class Corpus:
    def __init__(self):
        must(file_hash(HERE/'source_lock.json')=='HASH_4b359e168b','V2 source lock changed')
        manifest = read(HERE/'source_lock.json')
        for path, pin in manifest.items(): must(file_hash(ROOT/path)==pin, 'source drift '+path)
        for name in ('data','memory','tokens','section','reader','scoring','common','bindings'):
            resolved=Path(sys.modules['pmbench.memory'].__file__).with_name(name+'.py')
            must(file_hash(resolved)==manifest['experiments/personamem_v1/pmbench/'+name+'.py'],'loaded native module drift '+name)
        self.version = digest(manifest)
        self.cfg = native.config()
        self.tok = native.V4Tokenizer(expected_hash=self.cfg['tokenizer']['sha256'])
        self.meta = {v['question_id']:v for v in map(json.loads,(OLD/'questions.jsonl').read_bytes().splitlines())}
        plan = read(OLD/'schedule.json')
        self.cells = {(c['channel'],c['method']):c for c in plan['cells']}
        self.questions = {q.question_id:q for q in native.questions(ROOT/plan['sources']['official_questions']['path'],'32k')}
        self.contexts = {}
        for r in map(json.loads,(ROOT/plan['sources']['official_contexts']['path']).read_bytes().splitlines()):
            self.contexts.update(r)
        self.rows = {}
        with (V2/CSV).open(encoding='utf-8-sig',newline='') as f:
            for r in csv.DictReader(f):
                key = (r['panel'],r['method'],r['question_id'])
                q = self.questions[key[2]]
                must(key not in self.rows and key[:2] in self.cells and r['context']==q.shared_context_id and int(r['cutoff'])==q.end_index,'route')
                r['state'] = STATUS[r['status']]
                if r['state']=='PENDING' and key[1] not in FIRST: r['state']='BLOCKED'
                self.rows[key] = r
        counts=Counter(r['state'] for r in self.rows.values())
        must(len(self.rows)==30039 and len(self.questions)==589 and len(self.cells)==51 and counts['COMPLETED_VALID']==2502
             and counts['PENDING']+counts['BLOCKED']==27492,'scope')
        for qid,q in self.questions.items():
            h=self.contexts[q.shared_context_id][:q.end_index]
            must(digest(h)==self.meta[qid]['visible_history_sha256'] and digest(q.public())==self.meta[qid]['question_options_sha256'],'history hash')
        ns=[r['memory_store_or_archive'] for r in self.rows.values() if r['state'] in ('PENDING','BLOCKED')]
        must(len(set(ns))==len(ns),'namespace reused')
        self.context_limits={c['channel']:next(m['context_window'] for m in c['models'] if m['slug']==MODELS[c['channel']])
                             for c in read(ROOT/'reports/api_memory_precheck_20261204/channel_models_20261204.json')['channels']}
        self.verify_terra()
    def verify_terra(self):
        loc=OLD/'terra_stable_one'
        r=read(loc/'result.json'); intent=read(loc/'intent.json'); receipt=read(loc/'receipt.json')
        key=('gpt','no_memory',r['question_id']); a=self.rows[key]
        built=self.reader(key,[],self.meta[key[2]]['visible_history_sha256'])[0]
        raw=bytes.fromhex(receipt['raw_hex']); b=json.loads(raw)
        gold=gold_sidecar(HERE.parent/'personamem_v1/data/questions_32k.csv')[key[2]]
        returned=''.join(t['text'] for x in b['output'] if x['type']=='message' for t in x['content'] if t['type']=='output_text')
        must(returned==r['answer'] and r['gold']==gold and r['correct']==bool(official_score(returned,gold)[0]),'Terra official score')
        must(a['state']=='COMPLETED_VALID' and intent['task']['namespace']==a['memory_store_or_archive']==r['namespace']
             and intent['wire']==built and digest(built)==a['request_sha']==r['request_sha']==intent['request_sha']
             and hashbytes(raw)==receipt['response_sha']==r['response_sha']==a['answer_or_response_sha']
             and r['method']==key[1] and r['group']==intent['group']=='GPT-稳定' and intent['rate']=='0.25'
             and b['status']=='completed' and b['id']==r['response_id'] and b['model']==MODELS['gpt']
             and b['usage']==r['usage'] and b['usage']['output_tokens']==139 and receipt['http']==200
             and sha_text(b['instructions'])==INS and b['usage']['attribution']['request_fields']['instructions']['input_tokens']==4407
             and (b['temperature'],b['top_p'],b['reasoning']['effort'],b['max_output_tokens'])==(1,.98,'medium',None)
             and parse_prediction(r['answer'])==r['predicted']=='a' and r['correct'] is False,'Terra carry')
    def events(self,key):
        q=self.questions[key[2]]; return tuple(native.observations(self.contexts[q.shared_context_id][:q.end_index]))
    def config(self,key):
        return digest([self.version,MODELS[key[0]],key[1],'GPT-稳定/0.25' if key[0]=='gpt' else key[0]])
    def wire(self,key,request):
        return dict(model=MODELS[key[0]],input=request['messages'],store=False,temperature=0,top_p=1,
                    max_output_tokens=request['max_tokens'],reasoning={'effort':'none'},stream=False)
    def reader(self,key,chunks,history):
        p,m,qid=key
        must(history==self.meta[qid]['visible_history_sha256'],'foreign history')
        memory='\n\n'.join(chunks) if m=='full_history' else self.tok.pack(chunks,1024)
        req=native.payload(self.questions[qid].public(),memory,self.cfg,method=m,tokenizer=self.tok)
        metrics=validate_reader(req,self.tok,self.cfg)
        wire=self.wire(key,req)
        # UTF-8 bytes conservatively bound content token count for relay panels;
        # include role wrapping and the observed Terra instructions separately.
        size=len(canonical(wire['input']).encode())+256+256+(4407 if p=='gpt' else 0)
        if m=='full_history': must(size<=self.context_limits[p],'FULL_CONTEXT_CAPACITY')
        return wire,dict(metrics,memory_sha=digest(memory),context_bound=size)
    def prepare(self,key,embedder=None,seal=None):
        p,m,qid=key; r=self.rows[key]; ns=r['memory_store_or_archive']; q=self.questions[qid]
        must(m in FIRST,'adapter blocked')
        ev=self.events(key)
        must(len(ev)==int(r['events']),'event cursor')
        if m=='rolling_summary':return ev
        store=DenseRag(ns,embedder) if m=='naive_rag' else BaselineMemory(ns,m)
        if m!='no_memory':
            for i,b in enumerate(ev,1):local_result(store.await_ready(local_result(store.observe(b,i))))
        chunks=local_result(store.retrieve(q.question+'\n\n'+q.options_raw))
        wire,stats=self.reader(key,chunks,self.meta[qid]['visible_history_sha256'])
        stats.update(rank_sha=digest(chunks),chunks=len(getattr(store,'chunks',[])),rank_count=len(chunks),
                     store_sha=digest([ns,store.ready,digest(store.rows),digest(getattr(store,'chunks',[])),digest(getattr(store,'vectors',[]))]))
        if seal is not None:
            seal({'namespace':ns,'cursor':store.ready,'history':self.meta[qid]['visible_history_sha256'],
                  'observations':store.rows,'index_chunks':getattr(store,'chunks',[]),
                  'vectors':getattr(store,'vectors',[]),'ranked':chunks,'metrics':stats,'wire':wire})
        if m=='no_memory':must(stats['memory_section_tokens']==10 and not chunks,'empty memory')
        return wire,stats
