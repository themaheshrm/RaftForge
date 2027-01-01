"""Lists the commit pauses in the follow-up runs. Run from this directory."""
import glob
import gzip
import json
import re


def samples(d):
    return [json.loads(l) for l in gzip.open(d + 'samples.jsonl.gz', 'rt')]

rows=[]
for mode in ('liveness','sweep'):
    tot=[];good=[]; last=None
    for d in sorted(glob.glob(mode+'/*/'), key=lambda d: json.load(open(d+'run.json'))['started']):
        r=json.load(open(d+'run.json'))
        S=samples(d)
        ci=[max((m.get('raft_commit_index',0) for m in s['nodes'].values()),default=0) for s in S]
        rate=[(ci[i]-ci[i-1])/(S[i]['t']-S[i-1]['t']) for i in range(1,len(S))]
        med=sorted(rate)[len(rate)//2]
        slow=[x<0.25*med and ci[i+1]>1100 for i,x in enumerate(rate)]
        eps=[];i=0
        while i<len(slow):
            if slow[i]:
                j=i
                while j<len(slow) and slow[j]: j+=1
                if j-i>=2: eps.append((i,j))
                i=j
            else:i+=1
        for i,j in eps:
            t=S[i]['t']
            fl=sum(S[k+1]['host']['flushes']-S[k]['host']['flushes'] for k in range(i,j))
            ms=sum(S[k+1]['host']['flush_ms']-S[k]['host']['flush_ms'] for k in range(i,j))
            cpu=(S[j]['host']['cpu_some_us']-S[i]['host']['cpu_some_us'])/1e6/(S[j]['t']-S[i]['t'])
            iof=(S[j]['host']['io_full_us']-S[i]['host']['io_full_us'])/1e6/(S[j]['t']-S[i]['t'])
            tot.append((d,round(t-r['load_started'],1),j-i,round(ms/max(fl,1),1),round(cpu*100),round(iof*100),None if last is None else round(t-last)))
            last=t
        nf=[(S[k+1]['host']['flush_ms']-S[k]['host']['flush_ms'])/max(1,S[k+1]['host']['flushes']-S[k]['host']['flushes']) for k,s in enumerate(slow) if not s]
        good+=nf
        pauses=[]; pct=[]
        for n in range(1,r['nodes']+1):
            for m in re.finditer(r'^gc \d+ @\S+ (\d+)%: ([\d.]+)\+[\d.]+\+([\d.]+) ms clock',open(d+f'n{n}.log',errors='replace').read(),re.M):
                pct.append(int(m[1])); pauses.append(float(m[2])+float(m[3]))
        if pauses: rows.append((max(pct),max(pauses)))
    print(mode,'(run, s into load, seconds, ms/flush, cpu some %, io full %, s since previous)')
    for e in tot: print('  ',*e)
    good.sort(); print('  normal seconds ms/flush median %.2f p95 %.2f'%(good[len(good)//2],good[int(len(good)*.95)]))
print('gc max %% %d, max STW pause ms %.1f'%(max(a for a,b in rows),max(b for a,b in rows)))
