-- Whiteside County, IL (FIPS 17195) — Live Tax Parcel Foreclosures Docket

local function trim(s)
    if type(s) ~= "string" then
        return ""
    end
    return (s:gsub("^%s*(.-)%s*$", "%1"))
end

function fetch(ctx)
    local resp = mothball.http_get(
        "https://services.arcgis.com/l0M0OC6J9QAHCiGx/arcgis/rest/services/Tax_Parcel_Foreclosures_Only/FeatureServer/0/query",
        {
            where = "1=1",
            outFields = "OBJECTID,PARCELID,SITEADDRESS,DOCNAME,TRANSDT,SALEAMNT",
            f = "geojson",
            resultRecordCount = tostring(ctx.limit or 300),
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
            local id = trim(tostring(p.DOCNAME or p.PARCELID or p.OBJECTID or idx))
            local addr = trim(tostring(p.SITEADDRESS or ""))
            local parcel = trim(tostring(p.PARCELID or ""))
            local observed = ctx.today
            if type(p.TRANSDT) == "number" then
                observed = mothball.format_epoch_ms(p.TRANSDT)
            end
            mothball.emit_lead({
                name = if addr ~= "" then addr else ("Foreclosure Parcel " .. parcel),
                address = addr,
                lat = pt.lat,
                lon = pt.lon,
                category = "zombie_commercial",
                signal = {
                    signal_key = "plugin:whiteside_foreclosure:" .. id,
                    signal_type = "foreclosure_docket",
                    weight = 35,
                    is_kill_signal = false,
                    summary = "Tax Parcel Foreclosure filing #" .. id .. (if parcel ~= "" then (" (Parcel " .. parcel .. ")") else ""),
                    observed_at = observed,
                },
            })
        end
    end
end
