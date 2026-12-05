import json,sys,glob,os
# usage: summarize.py tag1 tag2 ... (DF json in ~/pg/results, polars jsonl tags start with polars:)
def load_df(tag):
    d=json.load(open(os.path.expanduser(f"~/pg/results/{tag}.json")))
    out={}
    for q in d["queries"]:
        n=int(q["query"].split()[-1]); its=[i["elapsed"] for i in q["iterations"]]
        if its: out[n]=min(its)
    return out
def load_polars(tag):
    out={}
    for f in glob.glob(os.path.expanduser(f"~/git/polars-2.0-benchmark/results/{tag}/*.json")):
        r=json.load(open(f))
        if r.get("status")!="ok": continue
        n=int(r["query"].lstrip("q")); out[n]=min(out.get(n,1e18),r["wall_time_s"]*1000)
    return out
def load_qe2(pat):
    out={}
    for f in glob.glob(os.path.expanduser(pat)):
        for line in open(f):
            p=line.split()
            if len(p)>3 and p[0].startswith("q") and p[1]=="ok":
                n=int(p[0][1:]); out[n]=min(out.get(n,1e18),float(p[2]))
    return out
cols=[]
for a in sys.argv[1:]:
    name,_,src=a.partition("=")
    cols.append((name, load_polars(src[2:]) if src.startswith("p:") else load_qe2(src[2:]) if src.startswith("q:") else load_df(src or name)))
print("query "+" ".join(f"{n:>12}" for n,_ in cols))
tot=[0]*len(cols)
for q in range(1,23):
    vals=[c.get(q) for _,c in cols]
    print(f"q{q:<4} "+" ".join(f"{v:12.0f}" if v else f"{'-':>12}" for v in vals))
    for i,v in enumerate(vals): tot[i]+= v or 0
print("total "+" ".join(f"{v:12.0f}" for v in tot))
