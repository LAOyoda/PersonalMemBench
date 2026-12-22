"""Review excerpts. Deployment globals, run records and entry points omitted."""

import sys,os,subprocess,tempfile,socket,json,hashlib,types,pwd,contextlib,time,sqlite3

from pathlib import Path

def digest(b):return hashlib.sha256(b).hexdigest()

class Private:
 def __init__(self,**params):
  self.work=tempfile.TemporaryDirectory(dir='/tmp',prefix='h211-')
  self.home=self.work.name;os.chown(self.home,uid.pw_uid,uid.pw_gid)
  assert Path(params['data_dir']).resolve().is_relative_to(B) and uid.pw_uid>0
  self.user=params['username'];self.secret=os.urandom(21).hex()
  with socket.socket() as sk:sk.bind(('127.0.0.1',0));self.port=sk.getsockname()[1]
  self.live=False;instances.append(self)
 def run(self,name,*args,inp=None):
  r=subprocess.run([str(base/name),*args],cwd=self.home,user=uid.pw_uid,group=uid.pw_gid,extra_groups=[],input=inp,capture_output=True,timeout=60,env=dict(PATH='/usr/bin:/bin',HOME=self.home,LD_LIBRARY_PATH=str(base.parent/'lib'),PGHOST=self.home,PGPORT=str(self.port),PGUSER=self.user))
  if r.returncode:raise RuntimeError(name+' failed '+str(r.returncode))
 def start(self):
  path=Path(self.home)/'access'
  path.write_text(self.secret+'\n');path.chmod(0o600);os.chown(path,uid.pw_uid,uid.pw_gid)
  self.run('initdb','-D','db','--no-locale','--encoding=UTF8','--auth-local=trust','--auth-host=scram-sha-256','--pwfile='+str(path),'-U',self.user)
  self.run('pg_ctl','-D','db','-o',f'-h 127.0.0.1 -k {self.home} -p {self.port} -c shared_buffers=24MB','-l','db.log','-w','start')
  self.live=True;self.run('createdb','pmb_hindsight')
  return types.SimpleNamespace(port=self.port,running=True,uri=f'postgresql://{self.user}:{self.secret}@127.0.0.1:{self.port}/pmb_hindsight')
 def stop(self):
  if self.live:self.run('pg_ctl','-D','db','-m','fast','-w','stop');self.live=False

def fence(e,a):
 if e in ('socket.connect','socket.getaddrinfo','socket.sendto'):
  host=a[0]if e=='socket.getaddrinfo'else a[1][0]
  if host not in ('127.0.0.1','::1','localhost'):raise RuntimeError('offline')
