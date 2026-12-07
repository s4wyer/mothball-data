-- Detroit Land Bank Authority (DLBA) Owned Properties Inventory (FIPS 26163)

local function trim(s)
    if type(s) ~= "string" then
        return ""
    end
    return (s:gsub("^%s*(.-)%s*$", "%1"))
end

function fetch(ctx)
    local resp = mothball.http_get(
        "https://services2.arcgis.com/qvkbeam7Wirps6zC/ArcGIS/rest/services/DLBA_Owned_Properties/FeatureServer/0/query",
        {
            where = "1=1",
            outFields = "OBJECTID,name,parcel_id,inventory_status_socrata,neighborhood",
            f = "geojson",
            resultRecordCount = tostring(ctx.limit or 500),
        }
    )
    local data = mothball.json_decode(resp.body)
    if type(data) ~= "table" or type(data.features) ~= "table" then
        return
    end

    for idx, feat in ipairs(data.features) do
        local pt = mothball.geometry_centroid(feat.geometry)
        if pt then
            local p = feat.properties or {}
            local parcel = trim(tostring(p.parcel_id or p.OBJECTID or idx))
            local addr = trim(tostring(p.name or ""))
            local inv = trim(tostring(p.inventory_status_socrata or "DLBA Owned"))
            local hood = trim(tostring(p.neighborhood or ""))
            local summary = "Detroit Land Bank Authority: " .. inv
            if hood ~= "" then
                summary = summary .. " (" .. hood .. ")"
            end
            mothball.emit_lead({
                name = if addr ~= "" then addr else ("DLBA Parcel " .. parcel),
                address = if addr ~= "" then (addr .. ", Detroit, MI") else "",
                lat = pt.lat,
                lon = pt.lon,
                category = "zombie_commercial",
                signal = {
                    signal_key = "plugin:detroit_dlba:" .. parcel,
                    signal_type = "land_bank_inventory",
                    weight = 35,
                    is_kill_signal = false,
                    summary = summary,
                    observed_at = ctx.today,
                },
            })
        end
    end
end
