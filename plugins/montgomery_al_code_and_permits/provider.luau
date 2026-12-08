-- City of Montgomery, AL (FIPS 01101)
-- 1. HostedDatasets/Code_Violations: Open/lien-filed code violations (+30 code_enforcement)
-- 2. HostedDatasets/City_Owned_Properities: City-owned / land-banked properties (+35 land_bank_inventory)
-- 3. HostedDatasets/Construction_Permits: Demolition permits (-100 demolition_permit kill signals)

local function trim(s)
    if type(s) ~= "string" then
        return ""
    end
    return (s:gsub("^%s*(.-)%s*$", "%1"))
end

function fetch(ctx)
    local limit = tostring(ctx.limit or 300)

    -- 1. Code Violations (excluding DEBUG_TEST rows)
    local cv_resp = mothball.http_get(
        "https://gis.montgomeryal.gov/server/rest/services/HostedDatasets/Code_Violations/FeatureServer/0/query",
        {
            where = "CaseStatus <> 'DEBUG_TEST' AND (CaseStatus = 'OPEN' OR LienStatus LIKE '%Lien%')",
            outFields = "OBJECTID,OffenceNum,CaseDate,CaseType,CaseStatus,LienStatus,Address1,ComplaintRem",
            f = "geojson",
            resultRecordCount = limit,
        }
    )
    local cv_data = mothball.json_decode(cv_resp.body)
    if type(cv_data) == "table" and type(cv_data.features) == "table" then
        for idx, feat in ipairs(cv_data.features) do
            local pt = mothball.geometry_centroid(feat.geometry)
            if pt then
                local p = feat.properties or {}
                local id = trim(tostring(p.OffenceNum or p.OBJECTID or idx))
                local addr = trim(tostring(p.Address1 or ""))
                local ctype = trim(tostring(p.CaseType or "Code Violation"))
                local rem = trim(tostring(p.ComplaintRem or ""))
                local observed = trim(tostring(p.CaseDate or ""))
                if #observed >= 10 then
                    observed = string.sub(observed, 1, 10)
                else
                    observed = ctx.today
                end
                local summary = "Montgomery AL " .. ctype .. " (" .. trim(tostring(p.CaseStatus or "")) .. ")"
                if rem ~= "" then
                    summary = summary .. ": " .. string.sub(rem, 1, 140)
                end
                mothball.emit_lead({
                    name = if addr ~= "" then addr else ("Montgomery Violation " .. id),
                    address = if addr ~= "" then (addr .. ", Montgomery, AL") else "",
                    lat = pt.lat,
                    lon = pt.lon,
                    category = "industrial",
                    signal = {
                        signal_key = "plugin:mgm_code:" .. id,
                        signal_type = "code_enforcement",
                        weight = 30,
                        is_kill_signal = false,
                        summary = summary,
                        observed_at = observed,
                    },
                })
            end
        end
    end

    -- 2. City-Owned Properties (municipal inventory)
    local co_resp = mothball.http_get(
        "https://gis.montgomeryal.gov/server/rest/services/HostedDatasets/City_Owned_Properities/FeatureServer/0/query",
        {
            where = "1=1",
            outFields = "OBJECTID,PARCEL_NUM,OWNER1_1,MAIL_ST_NU,MAIL_ST_NA",
            f = "geojson",
            resultRecordCount = limit,
        }
    )
    local co_data = mothball.json_decode(co_resp.body)
    if type(co_data) == "table" and type(co_data.features) == "table" then
        for idx, feat in ipairs(co_data.features) do
            local pt = mothball.geometry_centroid(feat.geometry)
            if pt then
                local p = feat.properties or {}
                local parcel = trim(tostring(p.PARCEL_NUM or p.OBJECTID or idx))
                mothball.emit_lead({
                    name = "Montgomery City-Owned Parcel " .. parcel,
                    address = "",
                    lat = pt.lat,
                    lon = pt.lon,
                    category = "zombie_commercial",
                    signal = {
                        signal_key = "plugin:mgm_city_owned:" .. parcel,
                        signal_type = "land_bank_inventory",
                        weight = 35,
                        is_kill_signal = false,
                        summary = "City of Montgomery owned property (" .. parcel .. ")",
                        observed_at = ctx.today,
                    },
                })
            end
        end
    end

    -- 3. Commercial & Structural Demolition Permits (-100 kill signals)
    local dm_resp = mothball.http_get(
        "https://gis.montgomeryal.gov/server/rest/services/HostedDatasets/Construction_Permits/FeatureServer/0/query",
        {
            where = "UPPER(PermitDescription) LIKE '%DEMO%'",
            outFields = "OBJECTID,PermitNo,ParcelNo,IssuedDate,PermitStatus,PermitDescription",
            f = "geojson",
            resultRecordCount = limit,
        }
    )
    local dm_data = mothball.json_decode(dm_resp.body)
    if type(dm_data) == "table" and type(dm_data.features) == "table" then
        for idx, feat in ipairs(dm_data.features) do
            local pt = mothball.geometry_centroid(feat.geometry)
            if pt then
                local p = feat.properties or {}
                local pno = trim(tostring(p.PermitNo or p.OBJECTID or idx))
                local desc = trim(tostring(p.PermitDescription or "Demolition"))
                local desc_l = string.lower(desc)
                local pstatus = trim(tostring(p.PermitStatus or ""))
                local status_l = string.lower(pstatus)
                local is_partial = string.find(desc_l, "interior", 1, true) ~= nil
                    or string.find(desc_l, "selective", 1, true) ~= nil
                    or string.find(desc_l, "partial", 1, true) ~= nil
                local is_canceled = string.find(status_l, "cancel", 1, true) ~= nil
                    or string.find(status_l, "void", 1, true) ~= nil
                if not is_partial and not is_canceled then
                    local is_completed = string.find(status_l, "complet", 1, true) ~= nil
                        or string.find(status_l, "final", 1, true) ~= nil
                        or status_l == "closed"
                    local observed = trim(tostring(p.IssuedDate or ""))
                    if #observed >= 10 then
                        observed = string.sub(observed, 1, 10)
                    else
                        observed = ctx.today
                    end
                    mothball.emit_lead({
                        name = "Montgomery Demolition " .. pno,
                        address = "",
                        lat = pt.lat,
                        lon = pt.lon,
                        category = "industrial",
                        signal = {
                            signal_key = "plugin:mgm_demo:" .. pno,
                            signal_type = if is_completed then "demolition_permit" else "demolition_scheduled",
                            weight = if is_completed then -100 else 40,
                            is_kill_signal = is_completed,
                            kill_status = if is_completed then "demolished" else nil,
                            summary = "Montgomery AL Demolition Permit " .. pno .. " (" .. desc .. (if pstatus ~= "" then (", status=" .. pstatus) else "") .. ")",
                            observed_at = observed,
                        },
                    })
                end
            end
        end
    end

    -- 4. Expired / Lapsed Commercial Business Licenses (pvYEAR <= 2023)
    local bl_resp = mothball.http_get(
        "https://gis.montgomeryal.gov/server/rest/services/HostedDatasets/Business_License/FeatureServer/0/query",
        {
            where = "pvYEAR <= 2023 AND Full_Address IS NOT NULL",
            outFields = "OBJECTID,custDBA,Full_Address,pvYEAR,pvEXPIRE,scNAME",
            f = "geojson",
            resultRecordCount = limit,
        }
    )
    local bl_data = mothball.json_decode(bl_resp.body)
    if type(bl_data) == "table" and type(bl_data.features) == "table" then
        for idx, feat in ipairs(bl_data.features) do
            local pt = mothball.geometry_centroid(feat.geometry)
            if pt then
                local p = feat.properties or {}
                local id = trim(tostring(p.OBJECTID or idx))
                local dba = trim(tostring(p.custDBA or ""))
                local addr = trim(tostring(p.Full_Address or ""))
                local exp = trim(tostring(p.pvEXPIRE or ""))
                local observed = if #exp >= 10 then string.sub(exp, 1, 10) else ctx.today
                local cat = trim(tostring(p.scNAME or "Commercial"))
                mothball.emit_lead({
                    name = if dba ~= "" then dba elseif addr ~= "" then addr else ("Montgomery Expired License #" .. id),
                    address = if addr ~= "" then (addr .. ", Montgomery, AL") else "",
                    lat = pt.lat,
                    lon = pt.lon,
                    category = "zombie_commercial",
                    signal = {
                        signal_key = "plugin:mgm_lic_exp:" .. id,
                        signal_type = "license_revocation",
                        weight = 25,
                        is_kill_signal = false,
                        summary = "Montgomery AL expired commercial license (" .. cat .. ", expired " .. observed .. ")",
                        observed_at = observed,
                    },
                })
            end
        end
    end
end
