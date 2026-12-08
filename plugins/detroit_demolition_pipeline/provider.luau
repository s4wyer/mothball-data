-- City of Detroit Demolition Pipeline (ArcGIS FeatureServer — Scheduled Demolitions)
-- Buildings in the pipeline are slated for future demolition (standing high-urgency targets),
-- not yet razed, so we emit positive `demolition_scheduled` (+40) instead of a Demolished kill.

local function trim(s)
    if type(s) ~= "string" then
        return ""
    end
    return (s:gsub("^%s*(.-)%s*$", "%1"))
end

function fetch(ctx)
    local resp = mothball.http_get(
        "https://services2.arcgis.com/qvkbeam7Wirps6zC/ArcGIS/rest/services/city_demolition_pipeline/FeatureServer/0/query",
        {
            where = "1=1",
            outFields = "ObjectId,case_id,address,demolition_contract_group,is_commercial_demolition,is_emergency_demolition,latitude,longitude",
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
            local ext_id = trim(tostring(props.case_id or props.ObjectId or idx))
            local address = trim(props.address)
            local group = trim(props.demolition_contract_group)
            local summary = "Detroit Demolition Pipeline"
            if group ~= "" then
                summary = summary .. ": " .. group
            end

            mothball.emit_lead({
                name = if address ~= "" then address else ("Detroit Demolition #" .. ext_id),
                address = address,
                lat = lat,
                lon = lon,
                category = "industrial",
                signal = {
                    signal_key = "plugin:detroit_demolition_pipeline:" .. ext_id,
                    signal_type = "demolition_scheduled",
                    weight = 40,
                    is_kill_signal = false,
                    summary = summary,
                    observed_at = ctx.today,
                },
            })
        end
    end
end
