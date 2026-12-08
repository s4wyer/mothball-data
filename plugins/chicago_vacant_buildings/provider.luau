-- City of Chicago 311 Vacant and Abandoned Buildings (Socrata)

local function trim(s)
    if type(s) ~= "string" then
        return ""
    end
    return (s:gsub("^%s*(.-)%s*$", "%1"))
end

local function join_address(row)
    local parts = {}
    for _, key in ipairs({
        "address_street_number",
        "address_street_direction",
        "address_street_name",
        "address_street_suffix",
    }) do
        local v = trim(row[key])
        if v ~= "" then
            table.insert(parts, v)
        end
    end
    return table.concat(parts, " ")
end

function fetch(ctx)
    local limit = tostring(ctx.limit or 500)
    local resp = mothball.http_get("https://data.cityofchicago.org/resource/7nii-7srd.json", {
        ["$limit"] = limit,
        ["$order"] = "date_service_request_was_received DESC",
    })
    local rows = mothball.json_decode(resp.body)
    if type(rows) ~= "table" then
        return
    end

    for idx, row in ipairs(rows) do
        local lat = tonumber(row.latitude)
        local lon = tonumber(row.longitude)
        if lat and lon then
            local ext_id = trim(tostring(row.service_request_number or idx))
            local address = join_address(row)
            local name = if address ~= "" then address else ("Chicago 311 #" .. ext_id)
            local open_state = trim(row.is_building_open_or_boarded_)
            local occ_state = trim(row.is_the_building_currently_vacant_or_occupied_)
            local occ_lower = string.lower(occ_state)
            local observed = trim(row.date_service_request_was_received)
            if #observed >= 10 then
                observed = string.sub(observed, 1, 10)
            else
                observed = ctx.today
            end

            local signal_type = "vacant_building_registry"
            local weight = 35
            local is_kill = false
            local kill_status = nil

            if string.find(occ_lower, "demol", 1, true) then
                signal_type = "demolition_permit"
                weight = -100
                is_kill = true
                kill_status = "demolished"
            elseif string.find(occ_lower, "occupied", 1, true) then
                signal_type = "recent_commercial_permit"
                weight = -60
                is_kill = true
                kill_status = "active_use"
            end

            local summary = "Chicago 311 Vacant/Abandoned"
            if open_state ~= "" then
                summary = summary .. " (" .. open_state
                if occ_state ~= "" then
                    summary = summary .. ", " .. occ_state
                end
                summary = summary .. ")"
            end

            mothball.emit_lead({
                name = name,
                address = address,
                lat = lat,
                lon = lon,
                category = "zombie_commercial",
                signal = {
                    signal_key = "plugin:chicago_vacant_buildings:" .. ext_id,
                    signal_type = signal_type,
                    weight = weight,
                    is_kill_signal = is_kill,
                    kill_status = kill_status,
                    summary = summary,
                    observed_at = observed,
                },
            })
        end
    end
end
