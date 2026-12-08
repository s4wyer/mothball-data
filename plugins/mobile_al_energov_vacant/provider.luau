-- City of Mobile, AL (FIPS 01097) — Tyler EnerGov Citizen Self Service (CSS)
-- Queries Mobile's public EnerGov search API for:
--   1. Vacant Structure inspections & enforcement cases ("ME - Initial Vacant Structure", etc.)
--   2. Commercial/Building Demolition permits (kill signals: -100 / demolished)
-- Batch-resolves EnerGov MainParcel IDs against maps.cityofmobile.gov Parcel_Details_MS
-- to obtain exact parcel centroid coordinates (lat_y, long_x).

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

-- EnerGov MainParcel looks like "R022906400011117." or "R022910000001001.003."
-- Mobile Parcel_Details_MS expects "R022906400011117.000" or "R022910000001001.003".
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
    for _, k in ipairs({ "IssueDate", "ApplyDate", "RequestDate", "ScheduleDate", "CompleteDate", "FinalDate" }) do
        local v = item[k]
        if type(v) == "string" and #v >= 10 then
            return string.sub(v, 1, 10)
        end
    end
    return fallback
end

local function build_search_payload(keyword, page_num, page_size)
    local empty_criteria = {
        SearchMainAddress = false,
        PageNumber = 0,
        PageSize = 0,
    }
    return mothball.json_encode({
        Keyword = keyword,
        ExactMatch = false,
        SearchModule = 1,
        FilterModule = 1,
        SearchMainAddress = false,
        PageNumber = page_num,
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
end

local function search_energov(keyword, max_records)
    local results = {}
    local page_size = math.min(50, math.max(10, max_records))
    local max_pages = math.max(1, math.ceil(max_records / page_size))

    for page = 1, max_pages do
        local body = build_search_payload(keyword, page, page_size)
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
            if #results >= max_records then
                return results
            end
        end
        local total_pages = tonumber(parsed.Result.TotalPages) or page
        if page >= total_pages then
            break
        end
    end
    return results
end

-- Resolve a list of normalized parcel IDs -> { [parcel] = { lat, lon, address, class } }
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
                    outFields = "parcel,address,lat_y,long_x,class",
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
    local limit = tonumber(ctx.limit) or 500
    -- Keep per-query page count bounded proportionally to ctx.limit so small test runs finish quickly
    local vacant_cap = math.max(10, limit)
    local demo_cap = math.max(10, math.floor(limit / 2))

    local vacant_by_parcel = {}
    local demo_by_parcel = {}
    local parcel_set = {}
    local parcel_list = {}

    local function register_parcel(p)
        if p ~= "" and not parcel_set[p] then
            parcel_set[p] = true
            table.insert(parcel_list, p)
        end
    end

    -- 1. Vacant Structure inspections & cases
    local vacant_rows = search_energov("Vacant", vacant_cap)
    for _, item in ipairs(vacant_rows) do
        local ctype = trim(tostring(item.CaseType or ""))
        local cstatus = trim(tostring(item.CaseStatus or ""))
        local proj = trim(tostring(item.ProjectName or ""))
        local cnum = trim(tostring(item.CaseNumber or ""))
        local combined_l = string.lower(ctype .. " " .. proj)
        local status_l = string.lower(cstatus)

        local is_vacant_struct = string.find(combined_l, "vacant", 1, true) ~= nil
            and string.find(combined_l, "vacant lot", 1, true) == nil
        local is_cleared = string.find(status_l, "unfounded", 1, true) ~= nil
            or string.find(status_l, "resolved", 1, true) ~= nil
            or string.find(status_l, "canceled", 1, true) ~= nil
            or string.find(status_l, "cancelled", 1, true) ~= nil
            or status_l == "passed"

        local parcel = normalize_parcel(item.MainParcel)
        if is_vacant_struct and not is_cleared and parcel ~= "" and not vacant_by_parcel[parcel] then
            vacant_by_parcel[parcel] = {
                case_number = cnum,
                case_type = ctype,
                case_status = cstatus,
                address = trim(tostring(item.AddressDisplay or "")),
                observed_at = extract_date(item, ctx.today),
            }
            register_parcel(parcel)
        end
    end

    -- 2. Demolition Permits (kill signals)
    local demo_ok, demo_rows = pcall(function()
        return search_energov("Demolition", demo_cap)
    end)
    if demo_ok and type(demo_rows) == "table" then
        for _, item in ipairs(demo_rows) do
            local ctype = trim(tostring(item.CaseType or ""))
            local wclass = trim(tostring(item.CaseWorkclass or ""))
            local cstatus = trim(tostring(item.CaseStatus or ""))
            local cnum = trim(tostring(item.CaseNumber or ""))
            local combined_l = string.lower(ctype .. " " .. wclass)
            local status_l = string.lower(cstatus)

            local is_demo = string.find(combined_l, "demol", 1, true) ~= nil
            local is_completed_demo = status_l == "complete"
                or status_l == "completed"
                or status_l == "finaled"
            local is_scheduled_demo = status_l == "issued" or status_l == "approved"
            local parcel = normalize_parcel(item.MainParcel)
            if is_demo and (is_completed_demo or is_scheduled_demo) and parcel ~= "" and not demo_by_parcel[parcel] then
                demo_by_parcel[parcel] = {
                    case_number = cnum,
                    case_type = ctype,
                    case_status = cstatus,
                    completed = is_completed_demo,
                    address = trim(tostring(item.AddressDisplay or "")),
                    observed_at = extract_date(item, ctx.today),
                }
                register_parcel(parcel)
            end
        end
    end

    local coords = resolve_parcels(parcel_list)

    -- Emit vacant structure cases
    for parcel, rec in pairs(vacant_by_parcel) do
        local geo = coords[parcel]
        if geo then
            local addr = if rec.address ~= "" then rec.address else (if geo.address ~= "" then (geo.address .. ", Mobile, AL") else "")
            local is_commercial = geo.class == "2" or geo.class == "3"
            mothball.emit_lead({
                name = if addr ~= "" then addr else ("Mobile Vacant Structure " .. parcel),
                address = addr,
                lat = geo.lat,
                lon = geo.lon,
                category = if is_commercial then "zombie_commercial" else "industrial",
                signal = {
                    signal_key = "plugin:mobile_energov_vacant:" .. rec.case_number,
                    signal_type = "vacant_building_registry",
                    weight = 35,
                    is_kill_signal = false,
                    summary = "Mobile EnerGov " .. rec.case_type .. " (" .. rec.case_number .. ", status=" .. rec.case_status .. ")",
                    observed_at = rec.observed_at,
                },
            })
        end
    end

    -- Emit completed demolitions as kill signals and issued/approved permits as scheduled (+40)
    for parcel, rec in pairs(demo_by_parcel) do
        local geo = coords[parcel]
        if geo then
            local addr = if rec.address ~= "" then rec.address else (if geo.address ~= "" then (geo.address .. ", Mobile, AL") else "")
            mothball.emit_lead({
                name = if addr ~= "" then addr else ("Mobile Demolition " .. parcel),
                address = addr,
                lat = geo.lat,
                lon = geo.lon,
                category = "industrial",
                signal = {
                    signal_key = "plugin:mobile_energov_demo:" .. rec.case_number,
                    signal_type = if rec.completed then "demolition_permit" else "demolition_scheduled",
                    weight = if rec.completed then -100 else 40,
                    is_kill_signal = rec.completed,
                    kill_status = if rec.completed then "demolished" else nil,
                    summary = "Mobile EnerGov " .. rec.case_type .. " (" .. rec.case_number .. ", status=" .. rec.case_status .. ")",
                    observed_at = rec.observed_at,
                },
            })
        end
    end
end
