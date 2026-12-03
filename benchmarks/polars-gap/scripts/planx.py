import re,sys
# condense a dfbench --debug metrics plan
txt=open(sys.argv[1]).read()
sec=txt.split("=== Physical plan with metrics ===")[1].split("\n\n")[0]
for line in sec.splitlines():
    m=re.match(r"^(\s*)(\w+Exec)(.*)$",line)
    if not m: continue
    ind,name,rest=m.groups()
    def g(k):
        mm=re.search(k+r"=([^,\]]+)",rest); return mm.group(1) if mm else None
    head=re.sub(r"file_groups=\{[^}]*\}","",rest)
    head=re.sub(r", metrics=\[.*","",head)
    head=re.sub(r"pruning_predicate=.*?required_guarantees=\[[^\]]*\]","",head)
    extra=[]
    for k in ["output_rows","elapsed_compute","build_time","join_time","build_input_rows","input_rows","selectivity","pushdown_rows_pruned","pushdown_rows_matched","row_groups_pruned_statistics","skipped_aggregation_rows","time_calculating_group_ids","probe_hit_rate","avg_fanout"]:
        v=g(k)
        if v: extra.append(f"{k}={v}")
    print(f"{ind}{name}{head[:int(sys.argv[2]) if len(sys.argv)>2 else 200]}\n{ind}   [{' '.join(extra)}]")
