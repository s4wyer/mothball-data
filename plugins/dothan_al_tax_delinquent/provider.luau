-- Dothan / Houston County, AL (FIPS 01069)
-- Queries City of Dothan's official ArcGIS Online county parcel layer for parcels bid-in to
-- the State of Alabama for unpaid property taxes (exact 'STATE OF ALABAMA' owner match to
-- exclude ALDOT highways, state parks, and universities).

local function trim(s)
    if type(s) ~= "string" then
        return ""
    end
    return (s:gsub("^%s*(.-)%s*$", "%1"))
end

function fetch(ctx)
    local limit = tostring(ctx.limit or 300)
    local resp = mothball.http_get(
        "https://services.arcgis.com/UXN4FGWBfn79LLPC/arcgis/rest/services/Parcels_County_Current_050323/FeatureServer/0/query",
        {
            where = "UPPER(NAME) = 'STATE OF ALABAMA'",
            outFields = "OBJECTID,PARCEL_NUM,PPIN,NAME,ADDRESS_2,CITY,STATE",
            f = "geojson",
            resultRecordCount = limit,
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
            local parcel = trim(tostring(p.PARCEL_NUM or p.PPIN or p.OBJECTID or idx))
            local addr = trim(tostring(p.ADDRESS_2 or ""))
            if addr == "X" or addr == "x" then
                addr = ""
            end
            local city = trim(tostring(p.CITY or "Dothan"))
            local full_addr = if addr ~= "" then (addr .. ", " .. city .. ", AL") else ""

            mothball.emit_lead({
                name = if full_addr ~= "" then full_addr else ("Houston County Tax-Reverted Parcel " .. parcel),
                address = full_addr,
                lat = pt.lat,
                lon = pt.lon,
                category = "zombie_commercial",
                signal = {
                    signal_key = "plugin:dothan_tax:" .. parcel,
                    signal_type = "tax_delinquent_2y",
                    weight = 30,
                    is_kill_signal = false,
                    summary = "Houston County / Dothan AL State-held tax-delinquent parcel (" .. parcel .. ")",
                    observed_at = ctx.today,
                },
            })
        end
    end
end
