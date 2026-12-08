-- City of Mobile / Mobile County, AL (FIPS 01097)
-- Scrapes Alabama Dept. of Commerce's official WARN Act closure roster (madeinalabama.com/warn-list/),
-- filters strictly to permanent facility CLOSURES (excluding temporary layoffs) in Mobile County
-- municipalities, and geocodes each facility via:
--   1. City of Mobile Parcel_Details_MS commercial owner match (primary)
--   2. OSM Nominatim structured fallback (bounded strictly to ctx.bbox)

local WARN_URL = "https://www.madeinalabama.com/warn-list/"
local PARCEL_URL = "https://maps.cityofmobile.gov/arcgis/rest/services/Parcel_Details_MS/FeatureServer/0/query"
local NOMINATIM_URL = "https://nominatim.openstreetmap.org/search"

local MOBILE_CITIES = {
    ["mobile"] = true,
    ["prichard"] = true,
    ["saraland"] = true,
    ["theodore"] = true,
    ["tillmans corner"] = true,
    ["chickasaw"] = true,
    ["bayou la batre"] = true,
    ["semmes"] = true,
    ["satsuma"] = true,
    ["grand bay"] = true,
    ["citronelle"] = true,
    ["creola"] = true,
    ["mount vernon"] = true,
}

local STOP_WORDS = {
    ["inc"] = true,
    ["llc"] = true,
    ["pc"] = true,
    ["corp"] = true,
    ["corporation"] = true,
    ["company"] = true,
    ["co"] = true,
    ["ltd"] = true,
    ["lp"] = true,
    ["llp"] = true,
    ["the"] = true,
    ["and"] = true,
    ["for"] = true,
    ["of"] = true,
}

local function trim(s)
    if type(s) ~= "string" then
        return ""
    end
    return (s:gsub("^%s*(.-)%s*$", "%1"))
end

local function strip_html(s)
    local out = string.gsub(s or "", "<[^>]+>", " ")
    out = string.gsub(out, "&amp;", "&")
    out = string.gsub(out, "&#038;", "&")
    out = string.gsub(out, "&nbsp;", " ")
    out = string.gsub(out, "%s+", " ")
    return trim(out)
end

local function clean_company_name(raw)
    local s = string.gsub(raw or "", "[,%.]", " ")
    local kept = {}
    for word in string.gmatch(s, "%S+") do
        if not STOP_WORDS[string.lower(word)] then
            table.insert(kept, word)
        end
    end
    return table.concat(kept, " ")
end

local function parse_mdy_date(raw, fallback)
    local m, d, y = string.match(raw or "", "(%d%d?)/(%d%d?)/(%d%d%d%d)")
    if m and d and y then
        return string.format("%s-%02d-%02d", y, tonumber(m) or 1, tonumber(d) or 1)
    end
    return fallback
end

local function in_bbox(lat, lon, b)
    return lat >= b.south and lat <= b.north and lon >= b.west and lon <= b.east
end

local function geocode_via_mobile_parcels(clean_name)
    local tokens = {}
    for w in string.gmatch(clean_name, "[A-Za-z0-9]+") do
        if #w >= 4 and not STOP_WORDS[string.lower(w)] then
            table.insert(tokens, string.upper(w))
            if #tokens >= 2 then
                break
            end
        end
    end
    if #tokens == 0 then
        return nil
    end

    local clauses = {}
    for _, tok in ipairs(tokens) do
        table.insert(clauses, "UPPER(name) LIKE '%" .. tok .. "%'")
    end
    local ok, resp = pcall(function()
        return mothball.http_get(PARCEL_URL, {
            where = table.concat(clauses, " AND "),
            outFields = "parcel,name,address,lat_y,long_x",
            returnGeometry = "false",
            resultRecordCount = "2",
            f = "json",
        })
    end)
    if not ok or not resp or not resp.body then
        return nil
    end
    local data = mothball.json_decode(resp.body)
    if type(data) ~= "table" or type(data.features) ~= "table" or #data.features == 0 then
        return nil
    end
    local a = data.features[1].attributes or {}
    local lat = tonumber(a.lat_y)
    local lon = tonumber(a.long_x)
    if lat and lon then
        local addr = trim(tostring(a.address or ""))
        return {
            lat = lat,
            lon = lon,
            address = if addr ~= "" then (addr .. ", Mobile, AL") else "Mobile, AL",
            method = "mobile_parcel_owner",
        }
    end
    return nil
end

local function geocode_via_nominatim(clean_name, city, bbox)
    local ok, resp = pcall(function()
        return mothball.http_get(NOMINATIM_URL, {
            q = clean_name .. ", " .. city .. ", AL",
            format = "json",
            limit = "1",
        })
    end)
    if not ok or not resp or not resp.body then
        return nil
    end
    local arr = mothball.json_decode(resp.body)
    if type(arr) ~= "table" or #arr == 0 then
        return nil
    end
    local hit = arr[1]
    local lat = tonumber(hit.lat)
    local lon = tonumber(hit.lon)
    if lat and lon and in_bbox(lat, lon, bbox) then
        return {
            lat = lat,
            lon = lon,
            address = trim(tostring(hit.display_name or (city .. ", AL"))),
            method = "nominatim",
        }
    end
    return nil
end

function fetch(ctx)
    local limit = tonumber(ctx.limit) or 50
    local resp = mothball.http_get(WARN_URL, nil)
    local html = resp.body or ""

    local seen = {}
    local emitted = 0

    for row in string.gmatch(html, '<tr[^>]+fw%-warn%-list__items[^>]*>(.-)</tr>') do
        if emitted >= limit then
            break
        end
        local cells = {}
        for label, inner in string.gmatch(row, 'data%-label="([^"]+)"[^>]*>(.-)</td>') do
            cells[label] = strip_html(inner)
        end

        local kind_l = string.lower(cells["Closing or Layoff"] or "")
        local city = trim(cells["City"] or "")
        local city_l = string.lower(city)
        local company = trim(cells["Company"] or "")
        local clean_name = clean_company_name(company)

        -- Strict filter: permanent facility Closure in Mobile County (never temporary Layoffs)
        if string.find(kind_l, "closure", 1, true)
            and MOBILE_CITIES[city_l]
            and clean_name ~= ""
            and not seen[string.lower(clean_name)]
        then
            seen[string.lower(clean_name)] = true
            local geo = geocode_via_mobile_parcels(clean_name)
                or geocode_via_nominatim(clean_name, city, ctx.bbox)
            if geo then
                local planned_dt = parse_mdy_date(
                    cells["Planned Starting Date"] or cells["Initial Report Date"],
                    ctx.today
                )
                local emp = trim(cells["Planned # of Affected Employees"] or "")
                local cname_l = string.lower(company)
                local cat = if string.find(cname_l, "clinic", 1, true)
                    or string.find(cname_l, "hospital", 1, true)
                    or string.find(cname_l, "medical", 1, true)
                then "medical"
                else "industrial"

                local key_slug = string.gsub(string.lower(clean_name), "[^a-z0-9]+", "_")
                mothball.emit_lead({
                    name = company,
                    address = geo.address,
                    lat = geo.lat,
                    lon = geo.lon,
                    category = cat,
                    signal = {
                        signal_key = "plugin:mobile_warn:" .. key_slug .. ":" .. planned_dt,
                        signal_type = "warn_plant_closure",
                        weight = 40,
                        is_kill_signal = false,
                        summary = "Alabama WARN Act Permanent Closure: "
                            .. company
                            .. (if emp ~= "" then (" (" .. emp .. " employees)") else "")
                            .. " [geocoded via "
                            .. geo.method
                            .. "]",
                        observed_at = planned_dt,
                    },
                })
                emitted = emitted + 1
            end
        end
    end
end
