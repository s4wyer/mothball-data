-- City of Mobile, AL (FIPS 01097)
-- Layer 21: Tax Delinquent parcels (with taxsale_year)
-- Layer 20: Municipal Liens (weed/blight/demolition abatement liens)

local function trim(s)
    if type(s) ~= "string" then
        return ""
    end
    return (s:gsub("^%s*(.-)%s*$", "%1"))
end

local function build_mobile_address(p)
    local parts = {}
    for _, k in ipairs({ "gis_hsn", "gis_dir", "gis_stname", "gis_sttype" }) do
        local v = trim(tostring(p[k] or ""))
        if v ~= "" and v ~= "nil" then
            table.insert(parts, v)
        end
    end
    if #parts > 0 then
        return table.concat(parts, " ") .. ", Mobile, AL"
    end
    local road = trim(tostring(p.gis_roadname or ""))
    if road ~= "" then
        return road .. ", Mobile, AL"
    end
    return ""
end

function fetch(ctx)
    local limit = tostring(ctx.limit or 300)

    -- 1. Tax Delinquent Parcels (Layer 21)
    local tax_resp = mothball.http_get(
        "https://maps.cityofmobile.gov/arcgis/rest/services/Operational_Map_Data1_MS/FeatureServer/21/query",
        {
            where = "1=1",
            outFields = "objectid,parcel,keyx,taxsale_year,gis_hsn,gis_dir,gis_stname,gis_sttype,gis_roadname",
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
                local parcel = trim(tostring(p.parcel or p.keyx or p.objectid or idx))
                local addr = build_mobile_address(p)
                local yr = tonumber(p.taxsale_year)
                local observed = if yr and yr >= 1990 then (tostring(math.floor(yr)) .. "-01-01") else ctx.today
                local summary = "Mobile AL Tax Delinquent parcel " .. parcel
                if yr then
                    summary = summary .. " (tax sale year " .. tostring(math.floor(yr)) .. ")"
                end
                mothball.emit_lead({
                    name = if addr ~= "" then addr else ("Mobile Tax Delinquent " .. parcel),
                    address = addr,
                    lat = pt.lat,
                    lon = pt.lon,
                    category = "zombie_commercial",
                    signal = {
                        signal_key = "plugin:mobile_tax:" .. parcel,
                        signal_type = "tax_delinquent_2y",
                        weight = 30,
                        is_kill_signal = false,
                        summary = summary,
                        observed_at = observed,
                    },
                })
            end
        end
    end

    -- 2. Municipal Liens (Layer 20 — weed/blight/demolition liens)
    local lien_resp = mothball.http_get(
        "https://maps.cityofmobile.gov/arcgis/rest/services/Operational_Map_Data1_MS/FeatureServer/20/query",
        {
            where = "1=1",
            outFields = "objectid,parcel,keyx,ftype,fsubtype,origin_date,gis_hsn,gis_dir,gis_stname,gis_sttype,gis_roadname",
            f = "geojson",
            resultRecordCount = limit,
        }
    )
    local lien_data = mothball.json_decode(lien_resp.body)
    if type(lien_data) == "table" and type(lien_data.features) == "table" then
        for idx, feat in ipairs(lien_data.features) do
            local pt = mothball.geometry_centroid(feat.geometry)
            if pt then
                local p = feat.properties or {}
                local id = trim(tostring(p.objectid or p.parcel or idx))
                local parcel = trim(tostring(p.parcel or ""))
                local addr = build_mobile_address(p)
                local ftype = trim(tostring(p.ftype or "Municipal Lien"))
                local observed = ctx.today
                if type(p.origin_date) == "number" then
                    observed = mothball.format_epoch_ms(p.origin_date)
                end
                local ftype_l = string.lower(ftype)
                local is_demo = string.find(ftype_l, "demol", 1, true) ~= nil
                mothball.emit_lead({
                    name = if addr ~= "" then addr else ("Mobile Lien " .. parcel),
                    address = addr,
                    lat = pt.lat,
                    lon = pt.lon,
                    category = "industrial",
                    signal = {
                        signal_key = "plugin:mobile_lien:" .. id,
                        signal_type = if is_demo then "demolition_permit" else "code_enforcement",
                        weight = if is_demo then -100 else 30,
                        is_kill_signal = is_demo,
                        kill_status = if is_demo then "demolished" else nil,
                        summary = "Mobile AL Municipal Lien: " .. ftype .. (if parcel ~= "" then (" (" .. parcel .. ")") else ""),
                        observed_at = observed,
                    },
                })
            end
        end
    end
end
