"""Real local Mem0/A-MEM backends; every model call uses the supplied gateway.

No API key or provider transport is constructed here. The legacy controller's
fixture model label is only a backend constructor sentinel; it is replaced with
the frozen model before the gateway hashes, records and dispatches the request.
"""
import copy
import os
from pathlib import Path
from importlib import import_module
from .common import PROJECT, digest
from .memory import ExistingCoreBridge, resolve
from .bindings import legacy_imports, baseline_factory


class NativeCorePort(ExistingCoreBridge):
    evidence = 'NATIVE_BACKEND_UNIFIED_GATEWAY'
    async def observe(self, messages, index):
        self.controller.begin(self.namespace, index, digest(messages))
        receipt=await super().observe(messages, index)
        if self.controller.terminal_failures:
            raise RuntimeError('Native writer suppressed a controller/gateway failure; task must stop')
        return receipt

    async def close(self):
        if self.method == 'amem':
            self.adapter.backend.client._system.stop()
        else:
            await super().close()


def native_factory(folder, config, complete):
    """complete(op, payload) must be a durable controller-owned Gateway call."""
    legacy_imports()
    os.environ.update(HF_HUB_OFFLINE='1',TRANSFORMERS_OFFLINE='1',MEM0_TELEMETRY='False',
                      ANONYMIZED_TELEMETRY='FALSE',TOKENIZERS_PARALLELISM='false')
    baselines = baseline_factory(config)
    def create(ns, method):
        if method in ('no_memory','naive_rag','recent_window','full_history'):
            return baselines(ns, method)
        if method=='hindsight':
            # Candidate port is testable, while paid CLI certification still
            # excludes this method until its separate readiness gates pass.
            from .hindsight_bridge import HindsightBridge
            return HindsightBridge(ns,config,complete)
        if method not in ('mem0_oss','amem'):
            raise RuntimeError('HOLD: native method not certified: '+method)
        module=import_module('personalmembench.formal_stream_'+('mem0' if method=='mem0_oss' else 'amem')+'_v1.native')
        def writer(op, payload, input_hash, parser):
            request=copy.deepcopy(payload)
            request['model']=config['memory']['model']
            result=complete(op,request)
            parser(result['content'])
            return result['content'],False
        class Counter:
            calls=0
        controller=module.MemoryController(writer,Counter())
        root=Path(folder)/ns
        root.mkdir(parents=True,exist_ok=True)
        if method=='amem':
            from .amem_long import AMemCoreAdapter, logical_user_id
            user=logical_user_id(digest(config),ns,'official_v1')
            class TracedBackend(module.IsolatedBackend):
                def search_agentic_with_trace(self,query,k):
                    # Native consolidation rebuilds ChromaRetriever (at 100
                    # events), discarding the observation-only search proxy.
                    # Reattach instrumentation; do not change rank/algorithm.
                    from personalmembench.amem_sys.runtime import _SearchCaptureProxy
                    if not isinstance(self.system.retriever,_SearchCaptureProxy):
                        self.system.retriever=_SearchCaptureProxy(self.system.retriever)
                    return super().search_agentic_with_trace(query,k)
            backend=TracedBackend(PROJECT/'third_party/a_mem_sys',PROJECT/config['embedding']['local_path'],controller,root/'chroma')
            adapter=AMemCoreAdapter(user_id=user,dataset_hash=digest(config),trajectory_id=ns,variant='official_v1',
                work_dir=root/'adapter',backend=backend,config_hash=digest(config))
        else:
            from personalmembench.mem0_sys.adapter import Mem0CoreAdapter,Mem0RuntimeConfig
            runtime=Mem0RuntimeConfig(storage_root=root/'mem0',embedding_model_path=PROJECT/config['embedding']['local_path'],
                collection_name=ns,memory_model=module.FIXTURE_MODEL,memory_model_version='GATEWAY_CONFIG_'+digest(config)[:16],retrieve_k=20)
            backend=module.make_backend(runtime,controller,PROJECT/'third_party/mem0_oss_v2_0_8')
            adapter=Mem0CoreAdapter(user_id=ns,runtime=runtime,backend=backend)
        port=NativeCorePort(adapter,method)
        port.controller=controller
        return port
    return create
