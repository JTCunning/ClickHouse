# T5 of the A/B plan: the current tags subquery (sub_<k>.sql) with readImpl's concurrent-read thresholds against the defaults,
# interleaved per round (round 0 dropped). Prints one JSON line per (shape, max_threads, variant) and then the ratio and the
# two-sided Mann-Whitney p-value of "defaults" against "readimpl" (significant = ratio outside 0.95-1.05 and p < 0.005).
# Usage: CH=... PORT=... EXTRA_SETTINGS="max_threads_min_free_memory_per_thread=0" python3 t5.py <N> <shapes> <threads>
import subprocess, sys, json, statistics, time, os
CH=os.environ.get("CH","/root/nerve-workspace/tools/clickhouse/master/clickhouse"); PORT=os.environ.get("PORT","19000")
EXTRA=(", "+os.environ["EXTRA_SETTINGS"]) if os.environ.get("EXTRA_SETTINGS") else ""
def q(sql):
    r=subprocess.run([CH,"client","--port",PORT,"--max_query_size","1000000000","--queries-file","/dev/stdin"],input=sql,capture_output=True,text=True)
    if r.returncode: raise RuntimeError(r.stderr[:1500])
    return r.stdout
JOIN="join_algorithm='full_sorting_merge', optimize_read_in_order=1"
V={"readimpl":"merge_tree_min_bytes_for_concurrent_read=4194304, merge_tree_min_rows_for_concurrent_read=0",   # what readImpl sets on a bucketed table
   "defaults":"merge_tree_min_bytes_for_concurrent_read=251658240, merge_tree_min_rows_for_concurrent_read=163840"}
N=int(sys.argv[1]); run_id=str(int(time.time()))
for k in [int(x) for x in sys.argv[2].split(",")]:
    sql=f"SELECT sum(sipHash64(x)) FROM ({open(f'sub_{k}.sql').read()})"
    for mt in [int(x) for x in sys.argv[3].split(",")]:
        tag=lambda v:f"t{run_id}_{k}_{mt}_{v}"
        for i in range(N):
            order=list(V) if i%2==0 else list(V)[::-1]
            for v in order:
                q(f"{sql} SETTINGS {JOIN}, {V[v]}, max_threads={mt}{EXTRA}, log_queries=1, use_query_cache=0, log_comment='{tag(v)}#{i}' FORMAT Null")
        q("SYSTEM FLUSH LOGS")
        for v in V:
            d=json.loads(q(f"SELECT query_duration_ms, (ProfileEvents['UserTimeMicroseconds']+ProfileEvents['SystemTimeMicroseconds'])/1000, memory_usage FROM system.query_log WHERE type='QueryFinish' AND log_comment LIKE '{tag(v)}#%' AND log_comment!='{tag(v)}#0' FORMAT JSONCompact"))["data"]
            w=[float(r[0]) for r in d]
            print(json.dumps(dict(shape=k,max_threads=mt,variant=v,n=len(w),med=statistics.median(w),mn=min(w),mx=max(w),cpu=statistics.median(float(r[1]) for r in d),mem_mib=round(max(int(r[2]) for r in d)/2**20,1))),flush=True)
        s=q(f"""SELECT round(medianIf(query_duration_ms, v='defaults')/medianIf(query_duration_ms, v='readimpl'),3), round(tupleElement(mannWhitneyUTest('two-sided')(query_duration_ms, v='defaults'),2),5)
              FROM (SELECT query_duration_ms, extract(log_comment, '_([a-z]+)#') AS v FROM system.query_log WHERE type='QueryFinish' AND log_comment LIKE 't{run_id}\\_{k}\\_{mt}\\_%' AND log_comment NOT LIKE '%#0') FORMAT TSV""").split()
        print(json.dumps(dict(shape=k,max_threads=mt,defaults_vs_readimpl=float(s[0]),p=float(s[1]))),flush=True)
