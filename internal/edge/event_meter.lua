local socket = os.getenv("FUGUE_POLICY_SOCKET")
-- A stream may enqueue at most three receipts. Keep its reservation
-- until the policy process acknowledges the terminal update.
local updates = core.queue()
local function post(path, data)
    local response = core.httpclient():post{
        url = "http://127.0.0.1/" .. path, dst = "unix@" .. socket, timeout = 3000, body = data
    }
    if response and response.status == 200 then return response.body end
end
local meter = {id="fugue-meter",flags=filter.FLT_CFG_FL_HTX}
function meter:new()
    return setmetatable({up=0,down=0}, {__index=self})
end
function meter:start_analyze(txn,chn)
    filter.register_data_filter(self,chn)
end
function meter:http_payload(txn,msg)
    local n = msg:input()
    if msg:is_resp() then self.down = self.down + n else self.up = self.up + n end
end
function meter:http_end(txn,msg)
    if msg:is_resp() then
        self.complete = true
    else
        local key = txn:get_var("txn.token")
        if key then updates:push(key .. " upload " .. self.up .. " 0") end
    end
end
function meter:end_analyze(txn,chn)
    if not chn:is_resp() or self.ended then return end
    self.ended = true
    local key = txn:get_var("txn.token")
    if key then
        updates:push(table.concat({key, self.complete and "ok" or "abort", self.up, self.down}, " "))
    end
end
core.register_filter("meter", meter, function(f,args) return f end)
core.register_action("admission", {"http-req"}, function(txn)
    local f = txn.sf
    for header, _ in pairs(txn.http:req_get_headers()) do
        if string.sub(string.lower(header),1,8) == "x-fugue-" then return end
    end
    local length = f:req_hdr("content-length")
    if not length and f:method() == "GET" then length = "0" end
    if not length then return end
    local payload = table.concat({f:ssl_fc_sni() or "", f:req_hdr("host"), f:method(), f:path(), length, f:src(), f:ssl_fc_alpn() or ""}, "\n")
    local grant = post("grant", payload)
    if not grant then return end
    local key, pool = grant:match("^(%w+) (%w+)$")
    if not key then return end
    txn:set_var("txn.token",key)
    txn:set_var("txn.pool",pool)
end)
core.register_action("origin", {"http-res"}, function(txn)
    local key = txn:get_var("txn.token")
    local status = tonumber(txn.sf:status())
    if key and status and status >= 200 then updates:push(key .. " headers " .. status .. " 0") end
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
