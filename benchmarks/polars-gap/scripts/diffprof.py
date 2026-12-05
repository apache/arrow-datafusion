import collections,sys,re
def load(p):
    s=collections.Counter(); t=0
    for line in open(p):
        st,_,c=line.rstrip().rpartition(" "); c=int(c); t+=c
        f=st.split(";")[-1]
        f=re.sub(r"\{closure#\d+\}","{c}",f)
        s[f[:140]]+=c
    return s,t
a,ta=load(sys.argv[1]); b,tb=load(sys.argv[2])
print(f"total samples A={ta} B={tb}")
keys=sorted(set(a)|set(b), key=lambda k: -(a[k]+b[k]))[:int(sys.argv[3]) if len(sys.argv)>3 else 30]
for k in keys: print(f"{a[k]:7d} {b[k]:7d}  {k}")
