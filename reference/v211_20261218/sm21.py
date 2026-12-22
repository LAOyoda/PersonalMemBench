"""Review excerpts. Deployment globals, run records and entry points omitted."""

def facts(h):
 v=(F/h).read_bytes()
 assert hashlib.sha256(v).hexdigest()==h
 return json.loads(zlib.decompress(v))['facts']
