import collections,sys
# usage: top.py folded [N] [filter-substring-for-inclusive]
self_=collections.Counter(); incl=collections.Counter(); tot=0
for line in open(sys.argv[1]):
    st,_,c=line.rstrip().rpartition(" "); c=int(c); tot+=c
    fr=st.split(";"); self_[fr[-1]]+=c
    for f in set(fr): incl[f]+=c
N=int(sys.argv[2]) if len(sys.argv)>2 else 25
print("--- self"); [print(f"{100*c/tot:5.1f}% {f[:170]}") for f,c in self_.most_common(N)]
if len(sys.argv)>3:
    print("--- inclusive matching", sys.argv[3])
    for f,c in incl.most_common(4000):
        if sys.argv[3] in f: print(f"{100*c/tot:5.1f}% {f[:170]}")
