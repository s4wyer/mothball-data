-- San Francisco, CA (FIPS 06075) — Closed / Terminated Commercial Business Licenses (Socrata)

local function trim(s)
    if type(s) ~= "string" then
        return ""
    end
    return (s:gsub("^%s*(.-)%s*$", "%1"))
end

function fetch(ctx)
    local resp = mothball.http_get(
        "https://data.sfgov.org/resource/g8m3-pdis.json",
        {
            ["$where"] = "dba_end_date IS NOT NULL AND location IS NOT NULL",
            ["$limit"] = tostring(ctx.limit or 300),
            ["$order"] = "dba_end_date DESC",
        }
    )
    local rows = mothball.json_decode(resp.body)
    if type(rows) ~= "table" then
        return
    end

    for idx, row in ipairs(rows) do
        local pt = mothball.geometry_centroid(row.location)
        if pt then
            local id = trim(tostring(row.uniqueid or row.certificate_number or idx))
            local dba = trim(tostring(row.dba_name or row.ownership_name or ""))
            local addr = trim(tostring(row.full_business_address or ""))
            local end_dt = trim(tostring(row.dba_end_date or ""))
            if #end_dt >= 10 then
                end_dt = string.sub(end_dt, 1, 10)
            else
                end_dt = ctx.today
            end
            mothball.emit_lead({
                name = if dba ~= "" then dba elseif addr ~= "" then addr else ("SF Closed Business #" .. id),
                address = if addr ~= "" then (addr .. ", San Francisco, CA") else "",
                lat = pt.lat,
                lon = pt.lon,
                category = "zombie_commercial",
                signal = {
                    signal_key = "plugin:sf_closed_biz:" .. id,
                    signal_type = "license_revocation",
                    weight = 25,
                    is_kill_signal = false,
                    summary = "Closed commercial business registration (ended " .. end_dt .. ")",
                    observed_at = end_dt,
                },
            })
        end
    end
end
