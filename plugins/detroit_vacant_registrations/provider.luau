-- City of Detroit BSEED Vacant Property Registrations (ArcGIS FeatureServer)

local function trim(s)
    if type(s) ~= "string" then
        return ""
    end
    return (s:gsub("^%s*(.-)%s*$", "%1"))
end

function fetch(ctx)
    local resp = mothball.http_get(
        "https://services2.arcgis.com/qvkbeam7Wirps6zC/ArcGIS/rest/services/bseed_vacant_property_registrations/FeatureServer/0/query",
        {
            where = "1=1",
            outFields = "ObjectId,record_id,address,issued_date,owner_name,neighborhood,latitude,longitude",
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
        local lat = nil
        local lon = nil
        if type(feat.geometry) == "table" and feat.geometry.type == "Point" and type(feat.geometry.coordinates) == "table" then
            lon = tonumber(feat.geometry.coordinates[1])
            lat = tonumber(feat.geometry.coordinates[2])
        end
        if not lat or not lon then
            lat = tonumber(props.latitude)
            lon = tonumber(props.longitude)
        end

        if lat and lon then
            local ext_id = trim(tostring(props.record_id or props.ObjectId or idx))
            local address = trim(props.address)
            local owner = trim(props.owner_name)
            local hood = trim(props.neighborhood)
            local observed = trim(tostring(props.issued_date or ""))
            if #observed >= 10 then
                observed = string.sub(observed, 1, 10)
            else
                observed = ctx.today
            end

            local summary = "Detroit BSEED Vacant Property Registration"
            if hood ~= "" then
                summary = summary .. " — " .. hood
            end
            if owner ~= "" then
                summary = summary .. " (Owner: " .. owner .. ")"
            end

            mothball.emit_lead({
                name = if address ~= "" then address else ("Detroit Vacant #" .. ext_id),
                address = address,
                lat = lat,
                lon = lon,
                category = "industrial",
                signal = {
                    signal_key = "plugin:detroit_vacant_registrations:" .. ext_id,
                    signal_type = "vacant_building_registry",
                    weight = 35,
                    is_kill_signal = false,
                    summary = summary,
                    observed_at = observed,
                },
            })
        end
    end
end
