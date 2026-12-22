"""Review excerpts. Deployment globals, run records and entry points omitted."""

from pathlib import Path

def unique(pairs):
 if len(dict(pairs))!=len(pairs):raise ValueError("duplicate")
 return dict(pairs)

def strict(txt,cls):
 if txt.strip().startswith('```json\n') and txt.strip().endswith('```'):txt=txt.strip()[8:-3]
 x=json.loads(txt,object_pairs_hook=unique)
 schema=cls.model_json_schema()
 assert len(schema["properties"])==1 and len(schema["required"])==1
 key,=schema["required"]
 if type(x)==list and schema["properties"][key]['type']=='array':
  x={key:x}
 assert type(x)==dict and list(x)==[key] and type(x[key])==list
 m=cls.model_validate(x,strict=True)
 assert x==m.model_dump(mode='json',exclude_unset=True)
 obj=client._parse_structured_result(json.dumps(x,ensure_ascii=False),cls,response=None,model_name='kimi-k2.8')
 assert cls.model_validate(obj).model_dump()==m.model_dump()
 return len(x[key])
