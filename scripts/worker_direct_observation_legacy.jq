# Produce one bounded result for each expected legacy job. Ignore other nodes
# and never emit scrape URLs, arbitrary labels, or the original error text.
def outcome:
  ((.lastError // "") | ascii_downcase) as $error |
  if .health=="up" and $error=="" then "ok"
  elif $error|test("timeout|deadline exceeded") then "timeout"
  elif $error|test("returned http status") then "http_status"
  elif $error|test("x509|certificate|tls") then "tls"
  elif $error|test("connection refused|no route to host|network is unreachable") then "unreachable"
  elif $error=="" then "not_healthy" else "other" end;
select(.status=="success" and (.data.activeTargets|type)=="array") |
[.data.activeTargets[] | select(.labels.node==$node)] as $targets |
["fugue-kubernetes-nodes", "fugue-kubernetes-cadvisor"] | map(. as $job |
  [$targets[] | select(.labels.job==$job)] |
  {job:$job, outcome:(if length==1 then .[0]|outcome elif length==0 then "missing" else "duplicate" end)})
