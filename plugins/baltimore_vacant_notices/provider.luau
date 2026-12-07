-- Baltimore City DMA Vacant Building Notices (ArcGIS FeatureServer)

local function trim(s)
    if type(s) ~= "string" then
        return ""
    end
    return (s:gsub("^%s*(.-)%s*$", "%1"))
end

function fetch(ctx)
    local resp = mothball.http_get(
        "https://services1.arcgis.com/UWYHeuuJISiGmgXx/ArcGIS/rest/services/dma_vacant_notices/FeatureServer/0/query",
        {
            where = "NT = 'Vacant'",
            outFields = "OBJECTI,Address,NoticNm,DateNtc,NT,Nghbrhd",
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
                local ext_id = trim(tostring(props.OBJECTI or props.NoticNm or idx))
                local address = trim(props.Address)
                local notice = trim(props.NoticNm)
                local hood = trim(props.Nghbrhd)
                local observed = ctx.today
                if type(props.DateNtc) == "number" then
                    observed = mothball.format_epoch_ms(props.DateNtc)
                end

                local summary = "Baltimore Vacant Building Notice"
                if notice ~= "" then
                    summary = summary .. " #" .. notice
                end
                if hood ~= "" then
                    summary = summary .. " (" .. hood .. ")"
                end

                mothball.emit_lead({
                    name = if address ~= "" then address else ("Baltimore Notice #" .. ext_id),
                    address = address,
                    lat = lat,
                    lon = lon,
                    category = "zombie_commercial",
                    signal = {
                        signal_key = "plugin:baltimore_vacant_notices:" .. ext_id,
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
end
