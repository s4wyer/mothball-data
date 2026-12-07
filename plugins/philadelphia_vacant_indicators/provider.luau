-- Philadelphia L&I Open Unsafe & Vacant Violations (ArcGIS FeatureServer)

local function trim(s)
    if type(s) ~= "string" then
        return ""
    end
    return (s:gsub("^%s*(.-)%s*$", "%1"))
end

function fetch(ctx)
    local resp = mothball.http_get(
        "https://services.arcgis.com/fLeGjb7u4uXqeF9q/arcgis/rest/services/LI_VIOLATIONS/FeatureServer/0/query",
        {
            where = "(VIOLATIONDESCRIPTION LIKE '%UNSAFE%' OR VIOLATIONDESCRIPTION LIKE '%VACANT%') AND CASESTATUS = 'OPEN'",
            outFields = "OBJECTID,ADDRESS,VIOLATIONDESCRIPTION,CASEADDEDDATE,CASESTATUS",
            f = "geojson",
            resultRecordCount = tostring(ctx.limit or 500),
        }
    )
    local data = mothball.json_decode(resp.body)
    if type(data) ~= "table" or type(data.features) ~= "table" then
        return
    end

    for idx, feat in ipairs(data.features) do
        local props = feat.properties or {}
        if type(feat.geometry) == "table" and feat.geometry.type == "Point" and type(feat.geometry.coordinates) == "table" then
            local lon = tonumber(feat.geometry.coordinates[1])
            local lat = tonumber(feat.geometry.coordinates[2])
            if lat and lon then
                local ext_id = trim(tostring(props.OBJECTID or idx))
                local address = trim(props.ADDRESS)
                local desc = trim(props.VIOLATIONDESCRIPTION)
                local observed = ctx.today
                if type(props.CASEADDEDDATE) == "number" then
                    observed = mothball.format_epoch_ms(props.CASEADDEDDATE)
                end

                local summary = if desc ~= "" then ("Philadelphia L&I: " .. desc) else "Philadelphia L&I Unsafe/Vacant Violation"

                mothball.emit_lead({
                    name = if address ~= "" then address else ("Philadelphia Violation #" .. ext_id),
                    address = address,
                    lat = lat,
                    lon = lon,
                    category = "industrial",
                    signal = {
                        signal_key = "plugin:philadelphia_vacant_indicators:" .. ext_id,
                        signal_type = "code_enforcement",
                        weight = 30,
                        is_kill_signal = false,
                        summary = summary,
                        observed_at = observed,
                    },
                })
            end
        end
    end
end
