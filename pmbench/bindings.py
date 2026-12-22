"""Constructors are explicit: fixture evidence never implies a native-method result."""
import sys
from pathlib import Path
from .common import ROOT, PROJECT, read, digest
from .memory import ExistingCoreBridge, BaselineMemory, FixtureMemory, DenseRag

def legacy_imports():
    sys.path.insert(0,str(PROJECT/'src'))

def fixture_factory(folder, config):
    legacy_imports()
    from .amem_long import AMemCoreAdapter, logical_user_id
    from personalmembench.amem_sys.runtime import DeterministicMockAMemBackend
    from personalmembench.mem0_sys.adapter import Mem0CoreAdapter, Mem0RuntimeConfig
    from personalmembench.formal_dev.existing_memory_fixtures import Mem0FixtureBackend
    def create(ns, method):
        if method in ('no_memory','recent_window','full_history'):
            return BaselineMemory(ns,method)
        if method=='amem':
            user=logical_user_id(digest(config),ns,'official_v1')
            a=AMemCoreAdapter(user_id=user,dataset_hash=digest(config),trajectory_id=ns,variant='official_v1',
                work_dir=Path(folder)/ns,backend=DeterministicMockAMemBackend(),config_hash=digest(config))
            port=ExistingCoreBridge(a,method);port.evidence='EXISTING_AMEM_ADAPTER_MOCK_BACKEND'
            return port
        if method=='mem0_oss':
            runtime=Mem0RuntimeConfig(storage_root=Path(folder)/ns,embedding_model_path=Path(folder)/'UNUSED_FIXTURE',collection_name=ns,
                memory_model=config['reader']['model'],memory_model_version='OFFLINE_FIXTURE')
            port=ExistingCoreBridge(Mem0CoreAdapter(user_id=ns,runtime=runtime,backend=Mem0FixtureBackend()),method)
            port.evidence='EXISTING_MEM0_ADAPTER_MOCK_BACKEND'
            return port
        return FixtureMemory(ns,method)
    return create

def local_embedder(config):
    legacy_imports()
    from personalmembench.core_baselines.naive_rag_core_v1 import MiniLMEmbedder
    return MiniLMEmbedder(model_path=PROJECT/config['embedding']['local_path'],manifest_path=ROOT/'config/embedding.lock.json',device='cpu')

def baseline_factory(config):
    embedder=None
    def create(ns,method):
        nonlocal embedder
        if method in ('no_memory','recent_window','full_history'):
            return BaselineMemory(ns,method)
        if method=='naive_rag':
            if embedder is None:embedder=local_embedder(config)
            return DenseRag(ns,embedder)
        raise RuntimeError('HOLD: native constructor not yet certified for PersonaMem: '+method)
    return create
