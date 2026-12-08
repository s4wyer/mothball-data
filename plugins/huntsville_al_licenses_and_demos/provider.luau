-- City of Huntsville, AL (FIPS 01089)
-- 1. Licenses/LiquorLicenses/MapServer/1: Inactive Alcohol Beverage Licenses (+25 license_revocation)
-- 2. Licenses/BuildingPermits/MapServer/0: Demolition Permits (-100 demolition_permit kill signal)

local function trim(s)
    if type(s) ~= "string" then
        return ""
    end
    return (s:gsub("^%s*(.-)%s*$", "%1"))
end

function fetch(ctx)
    local limit = tostring(ctx.limit or 300)

    -- 1. Inactive Alcohol Beverage Licenses (Layer 1)
    local lic_resp = mothball.http_get(
        "https://maps.huntsvilleal.gov/server/rest/services/Licenses/LiquorLicenses/MapServer/1/query",
        {
            where = "1=1",
            outFields = "OBJECTID,BusinessName,LocDBA,Status,LastBusYear,ApplicationDate,Address,StreetName",
            f = "geojson",
            resultRecordCount = limit,
        }
    )
    local lic_data = mothball.json_decode(lic_resp.body)
    if type(lic_data) == "table" and type(lic_data.features) == "table" then
        for idx, feat in ipairs(lic_data.features) do
            local pt = mothball.geometry_centroid(feat.geometry)
            if pt then
                local p = feat.properties or {}
                local id = trim(tostring(p.OBJECTID or idx))
                local dba = trim(tostring(p.LocDBA or ""))
                local bname = trim(tostring(p.BusinessName or ""))
                local title = if dba ~= "" then dba elseif bname ~= "" then bname else ("Huntsville Inactive License #" .. id)
                local num = trim(tostring(p.Address or ""))
                local st = trim(tostring(p.StreetName or ""))
                local addr = trim(num .. " " .. st)
                if addr ~= "" then
                    addr = addr .. ", Huntsville, AL"
                end
                local yr = trim(tostring(p.LastBusYear or ""))
                local observed = if #yr == 4 then (yr .. "-12-31") else ctx.today
                mothball.emit_lead({
                    name = title,
                    address = addr,
                    lat = pt.lat,
                    lon = pt.lon,
                    category = "zombie_commercial",
                    signal = {
                        signal_key = "plugin:hsv_lic_inactive:" .. id,
                        signal_type = "license_revocation",
                        weight = 25,
                        is_kill_signal = false,
                        summary = "Huntsville AL Inactive Alcohol Beverage License (" .. trim(tostring(p.Status or "INACTIVE")) .. ", last year " .. yr .. ")",
                        observed_at = observed,
                    },
                })
            end
        end
    end

    -- 2. Demolition Permits (Layer 0 filtered by DemolitionType)
    local demo_resp = mothball.http_get(
        "https://maps.huntsvilleal.gov/server/rest/services/Licenses/BuildingPermits/MapServer/0/query",
        {
            where = "DemolitionType IS NOT NULL AND DemolitionType <> '' AND DemolitionType <> 'None'",
            outFields = "OBJECTID,PermitID,Address,OccupancyType,TypeOfWork,DemolitionType,Permit_Issue_DateTime",
            f = "geojson",
            resultRecordCount = limit,
        }
    )
    local demo_data = mothball.json_decode(demo_resp.body)
    if type(demo_data) == "table" and type(demo_data.features) == "table" then
        for idx, feat in ipairs(demo_data.features) do
            local pt = mothball.geometry_centroid(feat.geometry)
            if pt then
                local p = feat.properties or {}
                local pid = trim(tostring(p.PermitID or p.OBJECTID or idx))
                local addr = trim(tostring(p.Address or ""))
                local dtype = trim(tostring(p.DemolitionType or "Demolition"))
                local work = trim(tostring(p.TypeOfWork or ""))
                local demo_hay = string.lower(dtype .. " " .. work)
                local is_partial = string.find(demo_hay, "interior", 1, true) ~= nil
                    or string.find(demo_hay, "partial", 1, true) ~= nil
                    or string.find(demo_hay, "selective", 1, true) ~= nil
                if not is_partial then
                    local observed = ctx.today
                    if type(p.Permit_Issue_DateTime) == "number" then
                        observed = mothball.format_epoch_ms(p.Permit_Issue_DateTime)
                    end
                    mothball.emit_lead({
                        name = if addr ~= "" then addr else ("Huntsville Demo Permit #" .. pid),
                        address = if addr ~= "" then (addr .. ", Huntsville, AL") else "",
                        lat = pt.lat,
                        lon = pt.lon,
                        category = "industrial",
                        signal = {
                            signal_key = "plugin:hsv_demo:" .. pid,
                            signal_type = "demolition_permit",
                            weight = -100,
                            is_kill_signal = true,
                            kill_status = "demolished",
                            summary = "Huntsville AL Demolition Permit #" .. pid .. " (" .. dtype .. ")",
                            observed_at = observed,
                        },
                    })
                end
            end
        end
    end

    -- 3. Madison County / Huntsville State-held tax-delinquent parcels (ComcateAddresses)
    local tax_resp = mothball.http_get(
        "https://maps.huntsvilleal.gov/server/rest/services/CommunityDevelopment/ComcateAddresses/MapServer/0/query",
        {
            where = "UPPER(Owner_Name) = 'STATE OF ALABAMA'",
            outFields = "OBJECTID,Parcel_ID,Situs_Address,Situs_City,Owner_Name",
            f = "geojson",
            resultRecordCount = limit,
        }
    )
    local tax_data = mothball.json_decode(tax_resp.body)
    if type(tax_data) == "table" and type(tax_data.features) == "table" then
        for idx, feat in ipairs(tax_data.features) do
            local pt = mothball.geometry_centroid(feat.geometry)
            if pt then
                local p = feat.properties or {}
                local parcel = trim(tostring(p.Parcel_ID or p.OBJECTID or idx))
                local addr = trim(tostring(p.Situs_Address or ""))
                local city = trim(tostring(p.Situs_City or "Huntsville"))
                local full_addr = if addr ~= "" then (addr .. ", " .. city .. ", AL") else ""
                mothball.emit_lead({
                    name = if addr ~= "" then addr else ("Madison County Tax-Reverted " .. parcel),
                    address = full_addr,
                    lat = pt.lat,
                    lon = pt.lon,
                    category = "zombie_commercial",
                    signal = {
                        signal_key = "plugin:hsv_tax:" .. parcel,
                        signal_type = "tax_delinquent_2y",
                        weight = 30,
                        is_kill_signal = false,
                        summary = "Madison County / Huntsville AL State-held tax-delinquent parcel (" .. parcel .. ")",
                        observed_at = ctx.today,
                    },
                })
            end
        end
    end
end
