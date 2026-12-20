local socket = os.getenv("FUGUE_POLICY_SOCKET")
local updates = core.queue()
local function post(path, data)
    local response = core.httpclient():post{
        url = "http://127.0.0.1/" .. path, dst = "unix@" .. socket, timeout = 3000, body = data
    }
    if response and response.status == 200 then return response.body end
end
local announcements = {}
if os.getenv("FUGUE_PUBLIC_PROBE") == "1" then
    core.register_task(function()
        while true do
            local fresh = {}
            local data = post("announcements", "current") or ""
            for pool, until_sec in data:gmatch("(%w+) (%d+)\n") do
                fresh[pool] = tonumber(until_sec)
            end
            announcements = fresh
            core.msleep(1000)
        end
    end)
end
local meter = {id="fugue-meter",flags=filter.FLT_CFG_FL_HTX}
function meter:new()
    return setmetatable({}, {__index=self})
end
-- The native filter owns DATA. A Lua DATA callback would allocate a
-- transaction object per chunk and stall other streams during collection.
function meter:start_analyze(txn,chn)
    filter.register_data_filter(self,chn)
end
function meter:http_end(txn,msg)
    local key = txn:get_var("txn.token")
    if key and txn:get_var("txn.pool") and not self.uploaded and txn:get_var("txn.fugue_up_eom") == 1 then
        self.uploaded = true
        updates:push(key .. " upload " .. txn:get_var("txn.fugue_up") .. " 0")
    end
end
function meter:end_analyze(txn,chn)
    local key = txn:get_var("txn.token")
    if not key or self.ended then return end
    if not txn:get_var("txn.pool") then
        self.ended = true
        updates:push(key .. " withdrawn 0 0")
        return
    end
    local up = txn:get_var("txn.fugue_up")
    local down = txn:get_var("txn.fugue_down")
    if up == nil or down == nil then return end
    local complete = txn:get_var("txn.fugue_down_eom")
    if complete == nil or txn:get_var("txn.fugue_up_eom") == nil then
        core.Alert("Body accounting unavailable, retaining outstanding grant")
        return
    end
    self.ended = true
    updates:push(table.concat({key, complete == 1 and "ok" or "abort", up, down}, " "))
end
core.register_filter("meter", meter, function(f,args) return f end)
core.register_action("admission", {"http-req"}, function(txn)
    local f = txn.sf
    local host = txn:get_var("txn.authority")
    local sni = f:ssl_fc_sni()
    if not host or not sni then return end
    local headers = txn.http:req_get_headers()
    local direct = f:req_hdr("accept") == "text/event-stream" and
        not headers["upgrade"] and not headers["transfer-encoding"] and not headers["expect"]
    for header, _ in pairs(headers) do
        if string.sub(string.lower(header),1,8) == "x-fugue-" then direct = false end
    end
    local length = f:req_hdr("content-length")
    if (not length or length == "") and f:method() == "GET" then length = "0" end
    if not length or length == "" then direct = false end
    if not direct then
        if os.getenv("FUGUE_COMPAT") == "1" then txn:set_var("txn.pool","worker") end
        return
    end
    local payload = table.concat({sni:lower(), host, f:method(), f:path() or "", length, f:src(), f:ssl_fc_alpn() or "http/1.1"}, "\n")
    local grant = post("grant", payload)
    if grant == "worker" then txn:set_var("txn.pool","worker"); return end
    if not grant then return end
    -- Persist the transaction on the stream before requesting a pool.
    -- Even a lost claim reply can now produce a terminal withdrawal.
    if #grant ~= 32 or not grant:match("^[a-f0-9]+$") then return end
    txn:set_var("txn.token",grant)
    if txn:get_var("txn.token") ~= grant then return end
    local pool = post("claim", grant)
    if pool and #pool == 65 and pool:match("^p[a-f0-9]+$") then txn:set_var("txn.pool",pool) end
end)
core.register_action("origin", {"http-res"}, function(txn)
    local key = txn:get_var("txn.token")
    local status = tonumber(txn.sf:status())
    if key and txn:get_var("txn.pool") and status and status >= 200 then
        updates:push(key .. " headers " .. status .. " 0")
        local until_sec = announcements[txn:get_var("txn.pool")]
        if until_sec and core.now().sec < until_sec and txn.sf:ssl_fc_alpn() ~= "h3" then
            txn.http:res_set_header("alt-svc", 'h3=":443"; ma=60')
        end
    end
end)
core.register_task(function()
    while true do
        local batch = {updates:pop_wait()}
        while #batch < 64 do
            local line = updates:pop()
            if not line then break end
            batch[#batch+1] = line
        end
        local body = table.concat(batch, "\n")
        -- Retry only the idempotent receipt. No request body enters Lua.
        local delay = 100
        while post("receipt", body) ~= "ok" do
            core.msleep(delay)
            delay = math.min(delay * 2, 5000)
        end
    end
end)
