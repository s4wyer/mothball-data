-- Birmingham / Jefferson County, AL (FIPS 01073)
-- Queries Jefferson County GIS official Parcel layer for properties held by the
-- Birmingham Land Bank Authority (BLBA) — vacant/tax-delinquent quiet-title inventory.

local function trim(s)
    if type(s) ~= "string" then
        return ""
    end
    return (s:gsub("^%s*(.-)%s*$", "%1"))
end

function fetch(ctx)
    local limit = tostring(ctx.limit or 300)
    local resp = mothball.http_get(
        "https://jccgis.jccal.org/server/rest/services/Basemap/Parcels/MapServer/0/query",
        {
            where = "UPPER(OWNERNAME) LIKE '%BIRMINGHAM LAND BANK%'",
            outFields = "OBJECTID,PARCELID,ADDR_PSPR,OWNERNAME,Property_City,BLDG_IND,AssdValue",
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
            local parcel = trim(tostring(p.PARCELID or p.OBJECTID or idx))
            local addr = trim(tostring(p.ADDR_PSPR or ""))
            local city = trim(tostring(p.Property_City or "Birmingham"))
            local full_addr = if addr ~= "" then (addr .. ", " .. city .. ", AL") else ""
            local bldg_ind = trim(tostring(p.BLDG_IND or ""))
            local summary = "Birmingham Land Bank Authority owned parcel (" .. parcel .. ")"
            if bldg_ind ~= "" then
                summary = summary .. " [BLDG_IND=" .. bldg_ind .. "]"
            end

            mothball.emit_lead({
                name = if addr ~= "" then addr else ("BLBA Parcel " .. parcel),
                address = full_addr,
                lat = pt.lat,
                lon = pt.lon,
                category = "zombie_commercial",
                signal = {
                    signal_key = "plugin:bham_land_bank:" .. parcel,
                    signal_type = "land_bank_inventory",
                    weight = 35,
                    is_kill_signal = false,
                    summary = summary,
                    observed_at = ctx.today,
                },
            })
        end
    end

    -- 2. Jefferson County State-held tax-delinquent parcels (strict exact 'STATE OF ALABAMA' filter)
    local tax_resp = mothball.http_get(
        "https://jccgis.jccal.org/server/rest/services/Basemap/Parcels/MapServer/0/query",
        {
            where = "UPPER(OWNERNAME) LIKE 'STATE OF ALABAMA%' AND UPPER(OWNERNAME) NOT LIKE '%DEPT%' AND UPPER(OWNERNAME) NOT LIKE '%DEPARTMENT%' AND UPPER(OWNERNAME) NOT LIKE '%HWY%' AND UPPER(OWNERNAME) NOT LIKE '%UNIV%' AND UPPER(OWNERNAME) NOT LIKE '%BOARD%'",
            outFields = "OBJECTID,PARCELID,ADDR_PSPR,OWNERNAME,Property_City",
            f = "geojson",
            resultRecordCount = limit,
        }
    )
    local tax_data = mothball.json_decode(tax_resp.body)
    if type(tax_data) == "table" and type(tax_data.features) == "table" then
        for idx, feat in ipairs(tax_data.features) do
            local p = feat.properties or {}
            local owner_clean = string.upper(trim(tostring(p.OWNERNAME or "")))
            if owner_clean == "STATE OF ALABAMA" then
                local pt = mothball.geometry_centroid(feat.geometry)
                if pt then
                    local parcel = trim(tostring(p.PARCELID or p.OBJECTID or idx))
                    local addr = trim(tostring(p.ADDR_PSPR or ""))
                    local city = trim(tostring(p.Property_City or "Birmingham"))
                    local full_addr = if addr ~= "" then (addr .. ", " .. city .. ", AL") else ""
                    mothball.emit_lead({
                        name = if addr ~= "" then addr else ("Jefferson County Tax-Reverted " .. parcel),
                        address = full_addr,
                        lat = pt.lat,
                        lon = pt.lon,
                        category = "zombie_commercial",
                        signal = {
                            signal_key = "plugin:jeffco_tax:" .. parcel,
                            signal_type = "tax_delinquent_2y",
                            weight = 30,
                            is_kill_signal = false,
                            summary = "Jefferson County / Birmingham AL State-held tax-delinquent parcel (" .. parcel .. ")",
                            observed_at = ctx.today,
                        },
                    })
                end
            end
        end
    end
end
