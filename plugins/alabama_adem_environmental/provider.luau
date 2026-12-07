-- Alabama Dept. of Environmental Management (ADEM)
-- Covers ALL 67 Alabama counties (Mobile, Dothan, Birmingham, Huntsville, Montgomery, etc.)
-- 1. Brownfields FeatureServer (within county bounding box)
-- 2. UST_Sites MapServer filtered strictly to permanently closed tank sites (0 active tanks)

local function trim(s)
    if type(s) ~= "string" then
        return ""
    end
    return (s:gsub("^%s*(.-)%s*$", "%1"))
end

function fetch(ctx)
    local b = ctx.bbox
    local env = string.format("%.5f,%.5f,%.5f,%.5f", b.west, b.south, b.east, b.north)
    local limit = tostring(ctx.limit or 300)

    -- 1. ADEM Brownfields
    local bf_ok, bf_resp = pcall(function()
        return mothball.http_get(
            "https://gis.adem.alabama.gov/arcgis/rest/services/Brownfields/FeatureServer/0/query",
            {
                where = "1=1",
                geometry = env,
                geometryType = "esriGeometryEnvelope",
                inSR = "4326",
                spatialRel = "esriSpatialRelIntersects",
                outFields = "SiteNum,SiteName,MasterID,Address,City,County,Fcode,Lat,Lon",
                f = "geojson",
                resultRecordCount = limit,
            }
        )
    end)

    if bf_ok and bf_resp and bf_resp.body then
        local data = mothball.json_decode(bf_resp.body)
        if type(data) == "table" and type(data.features) == "table" then
            for idx, feat in ipairs(data.features) do
                local props = feat.properties or {}
                local pt = mothball.geometry_centroid(feat.geometry)
                local lat = if pt then pt.lat else tonumber(props.Lat)
                local lon = if pt then pt.lon else tonumber(props.Lon)
                if lat and lon then
                    local id = trim(tostring(props.MasterID or props.SiteNum or idx))
                    local name = trim(props.SiteName)
                    local addr = trim(props.Address)
                    local city = trim(props.City)
                    local full_addr = if addr ~= "" and city ~= "" then (addr .. ", " .. city .. ", AL") else addr
                    local fcode = trim(props.Fcode)
                    mothball.emit_lead({
                        name = if name ~= "" then name else ("ADEM Brownfield #" .. id),
                        address = full_addr,
                        lat = lat,
                        lon = lon,
                        category = "industrial",
                        signal = {
                            signal_key = "plugin:adem:bf:" .. id,
                            signal_type = "epa_environmental_site",
                            weight = 35,
                            is_kill_signal = false,
                            summary = "Alabama ADEM Brownfield site" .. (if fcode ~= "" then (" (" .. fcode .. ")") else ""),
                            observed_at = ctx.today,
                        },
                    })
                end
            end
        end
    end

    -- 2. ADEM Permanently Closed UST Sites (abandoned gas stations / industrial tank yards)
    local ust_ok, ust_resp = pcall(function()
        return mothball.http_get(
            "https://gis.adem.alabama.gov/arcgis/rest/services/UST_Sites/MapServer/0/query",
            {
                where = "CURRENTLY_IN_USE_TANKS_AT_SITE = 0 AND PERMANENT_CLOSED_TANKS_AT_SITE > 0",
                geometry = env,
                geometryType = "esriGeometryEnvelope",
                inSR = "4326",
                spatialRel = "esriSpatialRelIntersects",
                outFields = "SITE_SEQ_NUMBER,SITE_ID_COUNTY,SITE_ID_NUMBER,SITE_NAME,SITE_ADDRESS,SITE_CITY,PERMANENT_CLOSED_TANKS_AT_SITE,GPS_LAT_DEC_DEG,GPS_LONG_DEC_DEG",
                f = "geojson",
                resultRecordCount = limit,
            }
        )
    end)

    if ust_ok and ust_resp and ust_resp.body then
        local data = mothball.json_decode(ust_resp.body)
        if type(data) == "table" and type(data.features) == "table" then
            for idx, feat in ipairs(data.features) do
                local props = feat.properties or {}
                local pt = mothball.geometry_centroid(feat.geometry)
                local lat = if pt then pt.lat else tonumber(props.GPS_LAT_DEC_DEG)
                local lon = if pt then pt.lon else tonumber(props.GPS_LONG_DEC_DEG)
                if lat and lon then
                    local id = trim(tostring(props.SITE_SEQ_NUMBER or props.SITE_ID_NUMBER or idx))
                    local name = trim(props.SITE_NAME)
                    local addr = trim(props.SITE_ADDRESS)
                    local city = trim(props.SITE_CITY)
                    local full_addr = if addr ~= "" and city ~= "" then (addr .. ", " .. city .. ", AL") else addr
                    local closed_cnt = tostring(props.PERMANENT_CLOSED_TANKS_AT_SITE or "1")
                    mothball.emit_lead({
                        name = if name ~= "" then name else ("ADEM Closed UST #" .. id),
                        address = full_addr,
                        lat = lat,
                        lon = lon,
                        category = "industrial",
                        signal = {
                            signal_key = "plugin:adem:ust:" .. id,
                            signal_type = "epa_environmental_site",
                            weight = 30,
                            is_kill_signal = false,
                            summary = "Alabama ADEM permanently closed UST facility (" .. closed_cnt .. " closed tanks, 0 active)",
                            observed_at = ctx.today,
                        },
                    })
                end
            end
        end
    end

    -- 3. ADEM Industrial / C&D / MSW Landfills (within county bounding box)
    local lf_ok, lf_resp = pcall(function()
        return mothball.http_get(
            "https://gis.adem.alabama.gov/arcgis/rest/services/Landfills2024/MapServer/0/query",
            {
                where = "1=1",
                geometry = env,
                geometryType = "esriGeometryEnvelope",
                inSR = "4326",
                spatialRel = "esriSpatialRelIntersects",
                outFields = "FACILITY_ID,FACILITY_NAME,PERMIT_NO,ADDRESS,CITY,STATUS,FACILITY_DESC,LAT_DECIMAL,LON_DECIMAL",
                f = "geojson",
                resultRecordCount = limit,
            }
        )
    end)

    if lf_ok and lf_resp and lf_resp.body then
        local data = mothball.json_decode(lf_resp.body)
        if type(data) == "table" and type(data.features) == "table" then
            for idx, feat in ipairs(data.features) do
                local props = feat.properties or {}
                local pt = mothball.geometry_centroid(feat.geometry)
                local lat = if pt then pt.lat else tonumber(props.LAT_DECIMAL)
                local lon = if pt then pt.lon else tonumber(props.LON_DECIMAL)
                if lat and lon then
                    local id = trim(tostring(props.PERMIT_NO or props.FACILITY_ID or idx))
                    local name = trim(props.FACILITY_NAME)
                    local addr = trim(props.ADDRESS)
                    local city = trim(props.CITY)
                    local full_addr = if addr ~= "" and city ~= "" then (addr .. ", " .. city .. ", AL") else addr
                    local desc = trim(props.FACILITY_DESC)
                    mothball.emit_lead({
                        name = if name ~= "" then name else ("ADEM Landfill #" .. id),
                        address = full_addr,
                        lat = lat,
                        lon = lon,
                        category = "industrial",
                        signal = {
                            signal_key = "plugin:adem:lf:" .. id,
                            signal_type = "epa_environmental_site",
                            weight = 25,
                            is_kill_signal = false,
                            summary = "Alabama ADEM Landfill permit " .. id .. (if desc ~= "" then (" (" .. desc .. ")") else ""),
                            observed_at = ctx.today,
                        },
                    })
                end
            end
        end
    end
end
