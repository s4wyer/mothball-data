-- City of Mobile, AL (FIPS 01097)
-- Paginated ArcGIS ingestion across 5 official City of Mobile blight/vacancy layers:
--   1. Operational_Map_Data1_MS/FeatureServer/21 — Tax Delinquent parcels (~1,162)
--   2. Operational_Map_Data1_MS/FeatureServer/20 — Municipal Liens (weed/blight/demolition, ~2,157)
--   3. Operational_Map_Data1_MS/FeatureServer/25 — NRP Inventory (Neighborhood Renewal Program, ~34)
--   4. EG_Data_MS/MapServer/27                   — City Blight Survey (explicit vacant/utilities/damage/demo)
--   5. Operational_Map_Data1_MS/FeatureServer/30 — Blight Survey 2024 (~1,093)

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

local function format_plain_address(raw)
    local addr = trim(tostring(raw or ""))
    if addr == "" or addr == "nil" then
        return ""
    end
    if string.find(string.lower(addr), "mobile", 1, true) then
        return addr
    end
    return addr .. ", Mobile, AL"
end

-- Paginate an ArcGIS REST GeoJSON query in bounded slices so peak Luau VM RAM stays small
-- while still capturing every record past the old 300-row cap.
local function fetch_arcgis_pages(url, base_params, max_records, page_size, on_feature)
    local offset = 0
    local fetched = 0
    local cap = math.max(1, max_records)
    local psize = math.min(page_size, cap)

    while fetched < cap do
        local batch_count = math.min(psize, cap - fetched)
        local params = {}
        for k, v in pairs(base_params) do
            params[k] = v
        end
        params.f = "geojson"
        params.resultOffset = tostring(offset)
        params.resultRecordCount = tostring(batch_count)

        local resp = mothball.http_get(url, params)
        local data = mothball.json_decode(resp.body)
        if type(data) ~= "table" or type(data.features) ~= "table" then
            break
        end
        local feats = data.features
        local n = #feats
        if n == 0 then
            break
        end

        for i = 1, n do
            fetched = fetched + 1
            on_feature(feats[i], fetched)
        end

        offset = offset + n
        if n < batch_count then
            break
        end
    end
    return fetched
end

function fetch(ctx)
    local limit = tonumber(ctx.limit) or 2500
    local page_size = math.min(250, limit)

    -- 1. Tax Delinquent Parcels (Layer 21)
    fetch_arcgis_pages(
        "https://maps.cityofmobile.gov/arcgis/rest/services/Operational_Map_Data1_MS/FeatureServer/21/query",
        {
            where = "1=1",
            outFields = "objectid,parcel,keyx,taxsale_year,gis_hsn,gis_dir,gis_stname,gis_sttype,gis_roadname",
        },
        limit,
        page_size,
        function(feat, idx)
            local pt = mothball.geometry_centroid(feat.geometry)
            if not pt then
                return
            end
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
    )

    -- 2. Municipal Liens (Layer 20 — weed/blight/demolition abatement liens)
    fetch_arcgis_pages(
        "https://maps.cityofmobile.gov/arcgis/rest/services/Operational_Map_Data1_MS/FeatureServer/20/query",
        {
            where = "1=1",
            outFields = "objectid,parcel,keyx,ftype,fsubtype,origin_date,gis_hsn,gis_dir,gis_stname,gis_sttype,gis_roadname",
        },
        limit,
        page_size,
        function(feat, idx)
            local pt = mothball.geometry_centroid(feat.geometry)
            if not pt then
                return
            end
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
    )

    -- 3. NRP Inventory (Layer 25 — Neighborhood Renewal Program vacant/blighted inventory)
    local nrp_ok, nrp_err = pcall(function()
        fetch_arcgis_pages(
            "https://maps.cityofmobile.gov/arcgis/rest/services/Operational_Map_Data1_MS/FeatureServer/25/query",
            {
                where = "1=1",
                outFields = "objectid,parcel,keyx,ftype,file_number,rev_date,gis_hsn,gis_dir,gis_stname,gis_sttype,gis_roadname",
            },
            limit,
            page_size,
            function(feat, idx)
                local pt = mothball.geometry_centroid(feat.geometry)
                if not pt then
                    return
                end
                local p = feat.properties or {}
                local parcel = trim(tostring(p.parcel or p.keyx or p.objectid or idx))
                local addr = build_mobile_address(p)
                local status = trim(tostring(p.ftype or "Active"))
                local observed = ctx.today
                if type(p.rev_date) == "number" then
                    observed = mothball.format_epoch_ms(p.rev_date)
                end
                mothball.emit_lead({
                    name = if addr ~= "" then addr else ("Mobile NRP Parcel " .. parcel),
                    address = addr,
                    lat = pt.lat,
                    lon = pt.lon,
                    category = "industrial",
                    signal = {
                        signal_key = "plugin:mobile_nrp:" .. parcel,
                        signal_type = "land_bank_inventory",
                        weight = 35,
                        is_kill_signal = false,
                        summary = "Mobile AL NRP Inventory (" .. status .. ", parcel " .. parcel .. ")",
                        observed_at = observed,
                    },
                })
            end
        )
    end)
    if not nrp_ok then
        mothball.log("warn", "Mobile NRP Inventory layer failed: " .. tostring(nrp_err))
    end

    -- 4. EnerGov Blight Survey (EG_Data_MS/MapServer/27 — explicit vacant/utilities/structural fields)
    local eg_ok, eg_err = pcall(function()
        fetch_arcgis_pages(
            "https://maps.cityofmobile.gov/arcgis/rest/services/EG_Data_MS/MapServer/27/query",
            {
                where = "property_status = 'Active' AND (vacant = 'Y' OR resolution_after_survey = 'Demo')",
                outFields = "objectid_1,address,parcel,parcel_keyx,vacant,utilities_disconnected,roof_damage,wall_compromised,code_violations,score,score_discription,resolution_after_survey,structure_type,create_date",
            },
            limit,
            page_size,
            function(feat, idx)
                local pt = mothball.geometry_centroid(feat.geometry)
                if not pt then
                    return
                end
                local p = feat.properties or {}
                local id = trim(tostring(p.parcel_keyx or p.objectid_1 or idx))
                local addr = format_plain_address(p.address)
                local res_str = string.lower(trim(tostring(p.resolution_after_survey or "")))
                local is_demo = string.find(res_str, "demo", 1, true) ~= nil
                local stype = string.lower(trim(tostring(p.structure_type or "")))
                local cat = if string.find(stype, "comm", 1, true) then "zombie_commercial" else "industrial"
                local observed = ctx.today
                if type(p.create_date) == "number" then
                    observed = mothball.format_epoch_ms(p.create_date)
                end

                local flags = {}
                if trim(tostring(p.vacant or "")) == "Y" then
                    table.insert(flags, "vacant")
                end
                if trim(tostring(p.utilities_disconnected or "")) == "Y" then
                    table.insert(flags, "utilities disconnected")
                end
                if trim(tostring(p.roof_damage or "")) == "Y" then
                    table.insert(flags, "roof damage")
                end
                if trim(tostring(p.wall_compromised or "")) == "Y" then
                    table.insert(flags, "wall compromised")
                end
                if trim(tostring(p.code_violations or "")) == "Y" then
                    table.insert(flags, "code violations")
                end
                local desc = trim(tostring(p.score_discription or ""))
                local score_txt = if p.score ~= nil then ("score=" .. tostring(p.score)) else ""
                local summary = "Mobile AL Blight Survey"
                if desc ~= "" then
                    summary = summary .. " [" .. desc .. "]"
                end
                if score_txt ~= "" then
                    summary = summary .. " " .. score_txt
                end
                if #flags > 0 then
                    summary = summary .. ": " .. table.concat(flags, ", ")
                end

                mothball.emit_lead({
                    name = if addr ~= "" then addr else ("Mobile Blight Survey " .. id),
                    address = addr,
                    lat = pt.lat,
                    lon = pt.lon,
                    category = cat,
                    signal = {
                        signal_key = "plugin:mobile_eg_blight:" .. id,
                        -- Survey `resolution_after_survey = 'Demo'` is a recommendation on a standing
                        -- blighted structure, not a completed demolition.
                        signal_type = if is_demo then "demolition_scheduled" else "vacant_building_registry",
                        weight = if is_demo then 40 else 35,
                        is_kill_signal = false,
                        summary = summary,
                        observed_at = observed,
                    },
                })
            end
        )
    end)
    if not eg_ok then
        mothball.log("warn", "Mobile EG Blight Survey layer failed: " .. tostring(eg_err))
    end

    -- 5. Blight Survey 2024 (Layer 30 — citywide 2024 blight inventory)
    local b24_ok, b24_err = pcall(function()
        fetch_arcgis_pages(
            "https://maps.cityofmobile.gov/arcgis/rest/services/Operational_Map_Data1_MS/FeatureServer/30/query",
            {
                where = "1=1",
                outFields = "objectid,address,parcel_keyx,property_status,resolution_after_survey",
            },
            limit,
            page_size,
            function(feat, idx)
                local pt = mothball.geometry_centroid(feat.geometry)
                if not pt then
                    return
                end
                local p = feat.properties or {}
                local status_l = string.lower(trim(tostring(p.property_status or "")))
                if status_l == "resolved" then
                    return
                end
                local res_l = string.lower(trim(tostring(p.resolution_after_survey or "")))
                local is_demo = string.find(res_l, "demo", 1, true) ~= nil
                local id = trim(tostring(p.parcel_keyx or p.objectid or idx))
                local addr = format_plain_address(p.address)
                mothball.emit_lead({
                    name = if addr ~= "" then addr else ("Mobile Blight 2024 " .. id),
                    address = addr,
                    lat = pt.lat,
                    lon = pt.lon,
                    category = "industrial",
                    signal = {
                        signal_key = "plugin:mobile_blight2024:" .. id,
                        signal_type = if is_demo then "demolition_scheduled" else "code_enforcement",
                        weight = if is_demo then 40 else 30,
                        is_kill_signal = false,
                        summary = "Mobile AL Blight Survey 2024 (keyx " .. id .. ")",
                        observed_at = "2024-01-01",
                    },
                })
            end
        )
    end)
    if not b24_ok then
        mothball.log("warn", "Mobile Blight Survey 2024 layer failed: " .. tostring(b24_err))
    end
end
