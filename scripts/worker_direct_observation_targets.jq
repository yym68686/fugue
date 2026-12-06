def failure($health):
  ascii_downcase |
  if $health=="up" and .=="" then "none"
  elif test("sample limit") then "sample_limit"
  elif test("body size limit|response body too large") then "body_limit"
  elif test("x509|certificate|tls") then "tls"
  elif test("timeout|deadline exceeded") then "timeout"
  elif test("returned http status") then "http_status"
  elif test("connection refused|no route to host|network is unreachable") then "unreachable"
  elif .=="" then "not_scraped" else "other" end;
select(.status=="success") |
[.data.activeTargets[] | select(.scrapePool=="fugue-kubernetes-nodes-direct-canary" or
  .scrapePool=="fugue-kubernetes-cadvisor-direct-canary") |
  .health as $health |
  {job:.scrapePool, health:($health | if .=="up" or .=="down" then . else "unknown" end),
   durationSeconds:(.lastScrapeDuration | if type=="number" then . else null end),
   error:((.lastError // "") | failure($health))}]
