"""Provider-shaped responses for testing the ACTUAL Gateway and ledger offline."""
from .tokens import V4Tokenizer
from .reader import SYSTEM


class MockProvider:
    def __init__(self, config):
        self.config=config
        self.tokenizer=V4Tokenizer(expected_hash=config['tokenizer']['sha256'])
        self.calls=0
        self.fixtures={}

    def __call__(self, request):
        self.calls+=1
        messages=request['messages']
        if messages[0]['content']==SYSTEM:
            content='<final_answer>(a)'
        elif messages[-1]['content']==self.config['sentinel']['prompt']:
            content='PERSONAMEM_V1_SENTINEL_20261028'
        else:
            from .bindings import legacy_imports
            legacy_imports()
            from importlib import import_module
            name='amem' if messages[0]['content']=='You must respond with a JSON object.' else 'mem0'
            if name not in self.fixtures:
                self.fixtures[name]=import_module('personalmembench.formal_stream_'+name+'_v1.native').MemoryFixture()
            content=self.fixtures[name].complete(request)['content']
        n=sum(self.tokenizer.count(m['content']) for m in messages)
        body={'id':f'OFFLINE-{self.calls}','model':self.config['reader']['model'],
              'system_fingerprint':self.config['reader']['historical_fingerprint'],
              'choices':[{'message':{'content':content},'finish_reason':'stop'}],
              'usage':{'prompt_tokens':n,'prompt_cache_hit_tokens':0,'prompt_cache_miss_tokens':n,
                       'completion_tokens':self.tokenizer.count(content)}}
        return {'body':body,'headers':{},'offline_synthetic_receipt':True}
