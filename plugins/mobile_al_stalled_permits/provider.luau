-- City of Mobile, AL (FIPS 01097) — Stalled / Abandoned Commercial Permits
-- Queries Mobile's public Tyler EnerGov CSS API for commercial / non-residential permits
-- whose official status is "Abandoned" (e.g. stalled renovations, cancelled commercial
-- relocations such as 755 Bolling Bros Blvd / Hank Aaron Stadium, or uncompleted demolitions).
-- Filters strictly to commercial/non-residential cases (excluding single-family residential)
-- and batch-resolves exact coordinates via maps.cityofmobile.gov Parcel_Details_MS.

local ENERGOV_SEARCH_URL = "https://mobileal-energovpub.tylerhost.net/Apps/SelfService/api/energov/search/search"
local PARCEL_QUERY_URL = "https://maps.cityofmobile.gov/arcgis/rest/services/Parcel_Details_MS/FeatureServer/0/query"

local ENERGOV_HEADERS = {
    Accept = "application/json",
    tenantId = "1",
    tenantName = "EnerGov9105Prod",
}

local function trim(s)
    if type(s) ~= "string" then
        return ""
    end
    return (s:gsub("^%s*(.-)%s*$", "%1"))
end

local function normalize_parcel(raw)
    local p = trim(tostring(raw or ""))
    while string.sub(p, -1) == "." do
        p = string.sub(p, 1, -2)
    end
    if p == "" then
        return ""
    end
    if not string.find(p, ".", 1, true) then
        p = p .. ".000"
    end
    return p
end

local function extract_date(item, fallback)
    for _, k in ipairs({ "ApplyDate", "IssueDate", "ExpireDate", "RequestDate" }) do
        local v = item[k]
        if type(v) == "string" and #v >= 10 then
            return string.sub(v, 1, 10)
        end
    end
    return fallback
end

local function search_abandoned_pages(max_records)
    local results = {}
    local page_size = math.min(50, math.max(15, max_records * 3))
    local max_pages = math.max(1, math.min(12, math.ceil((max_records * 3) / page_size)))
    local empty_criteria = {
        SearchMainAddress = false,
        PageNumber = 0,
        PageSize = 0,
    }

    for page = 1, max_pages do
        local body = mothball.json_encode({
            Keyword = "Abandoned",
            ExactMatch = false,
            SearchModule = 1,
            FilterModule = 1,
            SearchMainAddress = false,
            PageNumber = page,
            PageSize = page_size,
            SortBy = "relevance",
            SortAscending = false,
            PlanCriteria = empty_criteria,
            PermitCriteria = empty_criteria,
            InspectionCriteria = empty_criteria,
            CodeCaseCriteria = empty_criteria,
            RequestCriteria = empty_criteria,
            BusinessLicenseCriteria = empty_criteria,
            ProfessionalLicenseCriteria = empty_criteria,
            LicenseCriteria = empty_criteria,
            ProjectCriteria = empty_criteria,
        })
        local resp = mothball.http_post(ENERGOV_SEARCH_URL, body, "application/json", ENERGOV_HEADERS)
        local parsed = mothball.json_decode(resp.body)
        if type(parsed) ~= "table" or not parsed.Success or type(parsed.Result) ~= "table" then
            break
        end
        local entities = parsed.Result.EntityResults
        if type(entities) ~= "table" or #entities == 0 then
            break
        end
        for i = 1, #entities do
            table.insert(results, entities[i])
        end
        local total_pages = tonumber(parsed.Result.TotalPages) or page
        if page >= total_pages or #results >= max_records * 3 then
            break
        end
    end
    return results
end

local function resolve_parcels(parcel_list)
    local resolved = {}
    local chunk_size = 40
    local i = 1
    while i <= #parcel_list do
        local quoted = {}
        local j = math.min(#parcel_list, i + chunk_size - 1)
        for k = i, j do
            local safe = string.gsub(parcel_list[k], "'", "")
            table.insert(quoted, "'" .. safe .. "'")
        end
        if #quoted > 0 then
            local ok, resp = pcall(function()
                return mothball.http_get(PARCEL_QUERY_URL, {
                    where = "parcel IN (" .. table.concat(quoted, ",") .. ")",
                    outFields = "parcel,address,lat_y,long_x,sq_feet,class",
                    returnGeometry = "false",
                    f = "json",
                })
            end)
            if ok and resp and resp.body then
                local data = mothball.json_decode(resp.body)
                if type(data) == "table" and type(data.features) == "table" then
                    for _, feat in ipairs(data.features) do
                        local a = feat.attributes or {}
                        local p = trim(tostring(a.parcel or ""))
                        local lat = tonumber(a.lat_y)
                        local lon = tonumber(a.long_x)
                        if p ~= "" and lat and lon then
                            resolved[p] = {
                                lat = lat,
                                lon = lon,
                                address = trim(tostring(a.address or "")),
                                sq_feet = tonumber(a.sq_feet),
                                class = trim(tostring(a.class or "")),
                            }
                        end
                    end
                end
            end
        end
        i = j + 1
    end
    return resolved
end

function fetch(ctx)
    local limit = tonumber(ctx.limit) or 300
    local raw_rows = search_abandoned_pages(limit)

    local by_parcel = {}
    local parcel_list = {}

    for _, item in ipairs(raw_rows) do
        if #parcel_list >= limit then
            break
        end
        local cnum = trim(tostring(item.CaseNumber or ""))
        local ctype = trim(tostring(item.CaseType or ""))
        local cstatus = trim(tostring(item.CaseStatus or ""))
        local proj = trim(tostring(item.ProjectName or ""))

        local status_l = string.lower(cstatus)
        local ctype_l = string.lower(ctype)
        local cnum_u = string.upper(cnum)

        -- Strict filter: commercial/non-residential building permits explicitly marked Abandoned
        local is_commercial = string.sub(cnum_u, 1, 5) == "BLDC-"
            or string.find(ctype_l, "commercial", 1, true) ~= nil
            or string.find(ctype_l, "non-residential", 1, true) ~= nil
        local is_res = string.find(ctype_l, "residential", 1, true) ~= nil
            and string.find(ctype_l, "non-residential", 1, true) == nil

        local parcel = normalize_parcel(item.MainParcel)
        if status_l == "abandoned" and is_commercial and not is_res and parcel ~= "" and not by_parcel[parcel] then
            by_parcel[parcel] = {
                case_number = cnum,
                case_type = ctype,
                project = proj,
                address = trim(tostring(item.AddressDisplay or "")),
                observed_at = extract_date(item, ctx.today),
            }
            table.insert(parcel_list, parcel)
        end
    end

    local coords = resolve_parcels(parcel_list)
    for _, parcel in ipairs(parcel_list) do
        local rec = by_parcel[parcel]
        local geo = coords[parcel]
        if rec and geo then
            local addr = if rec.address ~= "" then rec.address else (if geo.address ~= "" then (geo.address .. ", Mobile, AL") else "")
            local label = if rec.project ~= "" then rec.project elseif addr ~= "" then addr else ("Stalled Commercial Permit " .. rec.case_number)
            mothball.emit_lead({
                name = label,
                address = addr,
                lat = geo.lat,
                lon = geo.lon,
                category = "zombie_commercial",
                signal = {
                    signal_key = "plugin:mobile_stalled:" .. rec.case_number,
                    signal_type = "stalled_commercial_permit",
                    weight = 25,
                    is_kill_signal = false,
                    summary = "Mobile EnerGov Abandoned Commercial Permit: "
                        .. rec.case_type
                        .. " ("
                        .. rec.case_number
                        .. ")",
                    observed_at = rec.observed_at,
                },
            })
        end
    end
end
