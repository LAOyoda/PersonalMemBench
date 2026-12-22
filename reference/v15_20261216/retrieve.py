"""Review excerpts. Deployment globals, run records and entry points omitted."""

import re,math,numpy as np

from collections import Counter

from sklearn.cluster import KMeans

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

def unit(x):return x/max(np.linalg.norm(x),1e-12)

def retrieval(a,idx):
 q=a[-1];s,ids=idx.search(q[None,:],10);p=s[0][s[0]>=0]
 if not len(p):return [],'empty',0,None,None
 prob=np.exp(20*p-20*p.max()).astype(np.float32);prob/=prob.sum()+1e-12
 ent=float(-(prob*np.log(prob+1e-12)).mean());avg=float(p.mean())
 if avg>=.6 or (avg>.3 and ent<.2):
  return [int(i) for i,x in zip(ids[0],s[0]) if x>=.3],'fast',1,avg,ent
 seen=set();order=[];beam=[q];empty=False
 for depth in range(10):
  children=[]
  for v in beam:
   scores,i=idx.search(v[None,:],(3+depth)*2)
   items=[(int(j),float(b)) for b,j in zip(scores[0],i[0]) if b>=.3 and j not in seen]
   if not items:continue
   vec=a[[j for j,_ in items]];n=min(3,len(vec));lab=KMeans(n_clusters=n,random_state=42).fit_predict(vec)
   values=[.95*b-.05*max([float(np.dot(vec[k],vec[l])) for l in range(len(vec)) if k!=l] or [0.0]) for k,(j,b) in enumerate(items)]
   for h in range(n):
    part=np.where(lab==h)[0]
    if not len(part):empty=True;continue
    w=unit(.8*v+.2*unit(vec[part].mean(0))+q)
    children.append((sum(values[k] for k in part),w,[items[k][0] for k in part]))
  if not children:continue
  children.sort(key=lambda el:el[0],reverse=True)
  beam=[]
  for sc,w,found in children[:3]:
   beam.append(w)
   for j in found:
    if j not in seen:order.append(j);seen.add(j)
  if len(order)>=10:break
 return order[:10],'slow_empty_cluster' if empty else 'slow',depth+1,avg,ent

def terms(source):
    return re.findall(r"[^\W_]+", source.casefold(), flags=re.UNICODE)

def fuse(store, query):
    from personalmembench.core_baselines.naive_rag_core_v1 import _cosine
    chunks = store.chunks
    if not chunks:
        return []
    docs = [Counter(terms(chunk)) for chunk in chunks]
    lengths = [sum(doc.values()) for doc in docs]
    average_length = sum(lengths)/len(docs) or 1
    words = set(terms(query))
    frequency = Counter(word for doc in docs for word in words if word in doc)
    inverse = {word:math.log1p((len(docs)-n+0.5)/(n+0.5)) for word,n in frequency.items()}
    sparse = []
    for i, doc in enumerate(docs):
        normalizer = 1.2*(0.25+0.75*lengths[i]/average_length)
        score = sum(inverse[word]*doc[word]*2.2/(doc[word]+normalizer)
                    for word in sorted(words) if doc[word])
        if score>0:
            sparse.append((i,score))
    sparse_rank = [i for i,_ in sorted(sparse,key=lambda item:(-item[1],item[0]))[:80]]
    vector = store.embedder.encode([query])[0]
    dense_rank = sorted(range(len(chunks)),key=lambda i:(-_cosine(vector,store.vectors[i]),i))[:80]
    scores = Counter()
    for ranking in (dense_rank,sparse_rank):
        for rank,i in enumerate(ranking,1):
            scores[i] += 1/(60+rank)
    return sorted(scores,key=lambda i:(-scores[i],i))[:80]
