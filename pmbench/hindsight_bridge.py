"""Process boundary for the native Hindsight engine; API stays with controller."""
import json,os,subprocess,sys,time
from pathlib import Path
from .common import ROOT,PROJECT
from .bindings import local_embedder

class HindsightBridge:
    evidence='NATIVE_HINDSIGHT_PG_GATEWAY_CANDIDATE'
    def __init__(self,namespace,config,complete,*,fixture=False):
        self.namespace,self.config,self.complete=namespace,config,complete
        self.index=self.ready=0;self.embedder=self.ranker=None
        root=ROOT/'runtime/hindsight'/str(time.time_ns());root.mkdir(parents=True)
        self.root=root
        self.log=(root/'worker.stderr.log').open('w',encoding='utf-8')
        python=os.environ.get('PMBENCH_HINDSIGHT_PYTHON',str(PROJECT/'prospective_runtime/hindsight_v1_env/Scripts/python.exe'))
        env={k:v for k,v in os.environ.items() if not any(x in k.upper() for x in ('API_KEY','ACCESS_KEY','SECRET','AUTH_TOKEN'))}
        env.update(PYTHONUTF8='1',PYTHONIOENCODING='utf-8',HF_HUB_OFFLINE='1',TRANSFORMERS_OFFLINE='1')
        self.process=subprocess.Popen([python,'-u','-B',str(ROOT/'scripts/hindsight_budgetfix_worker.py')],cwd=ROOT,env=env,
            stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=self.log,text=True,encoding='utf-8',creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
        try:self.rpc({'namespace':namespace,'model':config['memory']['model'],'root':str(root),'fixture':fixture})
        except BaseException:
            self.process.stdin.close();self.process.wait(timeout=60);self.log.close();raise

    def send(self,item):self.process.stdin.write(json.dumps(item,ensure_ascii=False)+'\n');self.process.stdin.flush()
    def rpc(self,item):
        self.send(item)
        while True:
            line=self.process.stdout.readline()
            if not line:raise RuntimeError('Hindsight worker exited; inspect '+str(self.root))
            event=json.loads(line);kind=event['type']
            if kind=='result':return event['result']
            if kind=='error':raise RuntimeError(event['error']+'\n'+event.get('traceback',''))
            try:
                if kind=='api':result=self.complete(event['op'],event['payload'])
                elif kind=='embedding':
                    if self.embedder is None:self.embedder=local_embedder(self.config)
                    result=self.embedder.encode(event['texts'])
                elif kind=='rerank':
                    if self.ranker is None:
                        from sentence_transformers import CrossEncoder
                        self.ranker=CrossEncoder(str(PROJECT/'models/hindsight_v1/ms-marco-MiniLM-L-6-v2/HASH_975e45630e'),device='cpu')
                    result=self.ranker.predict(event['pairs'],batch_size=32,show_progress_bar=False).tolist()
                else:raise ValueError('Unknown callback')
                self.send({'type':'response','result':result})
            except BaseException as exc:
                self.send({'type':'error','error':str(exc)});raise

    async def observe(self,messages,index):
        if index!=self.index+1:raise ValueError('Noncontiguous Hindsight observation')
        messages=[{'role':'user','content':'[historical system message]\n'+m['content']} if m['role']=='system' else dict(m) for m in messages]
        value=self.rpc({'command':'observe','observation':{'turn':index,'user_id':self.namespace,'session_id':'official_history',
            'source_event_ref':self.namespace+f'/event_{index:04d}','messages':messages}})
        self.index=index
        return self.namespace,index
    async def await_ready(self,receipt):
        if receipt!=(self.namespace,self.index):raise ValueError('Foreign Hindsight receipt')
        self.ready=self.rpc({'command':'ready'})
        if self.ready!=self.index:raise RuntimeError('Hindsight not settled')
    async def retrieve(self,query):
        if self.ready!=self.index:raise RuntimeError('Hindsight pending work')
        return self.rpc({'command':'retrieve','cutoff':self.index,'query':query})
    async def close(self):
        if self.process.poll() is None:
            self.send({'command':'close'});self.process.wait(timeout=60)
        self.log.close()
