use crate::resp::*;

pub(in crate::resp) fn parse_geoadd(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 5, "geoadd")?;
    let key = args[1].clone();
    let mut nx = false;
    let mut xx = false;
    let mut ch = false;
    let mut idx = 2;
    while idx < args.len() {
        let opt = UpperArg::new(&args[idx]);
        if opt == "NX" {
            nx = true;
            idx += 1;
        } else if opt == "XX" {
            xx = true;
            idx += 1;
        } else if opt == "CH" {
            ch = true;
            idx += 1;
        } else {
            break;
        }
    }
    if !(args.len() - idx).is_multiple_of(3) || idx == args.len() || (nx && xx) {
        return Err(errors::SYNTAX.to_string());
    }
    let mut items = Vec::new();
    while idx < args.len() {
        let lon: f64 = std::str::from_utf8(&args[idx])
            .map_err(|_| errors::NOT_FLOAT)?
            .parse()
            .map_err(|_| errors::NOT_FLOAT)?;
        let lat: f64 = std::str::from_utf8(&args[idx + 1])
            .map_err(|_| errors::NOT_FLOAT)?
            .parse()
            .map_err(|_| errors::NOT_FLOAT)?;
        if lon < crate::geo::GEO_LON_MIN
            || lon > crate::geo::GEO_LON_MAX
            || lat < crate::geo::GEO_LAT_MIN
            || lat > crate::geo::GEO_LAT_MAX
        {
            return Err(format!(
                "invalid longitude,latitude pair {:.6},{:.6}",
                lon, lat
            ));
        }
        let member = args[idx + 2].clone();
        items.push((lon, lat, member));
        idx += 3;
    }
    Ok(Some(Command::Geoadd {
        key,
        items,
        nx,
        xx,
        ch,
    }))
}

pub(in crate::resp) fn parse_geodist(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    if args.len() < 4 || args.len() > 5 {
        return Err(arity_error("geodist"));
    }
    let key = args[1].clone();
    let m1 = args[2].clone();
    let m2 = args[3].clone();
    let unit = if args.len() == 5 {
        Some(crate::geo::GeoUnit::parse(&String::from_utf8_lossy(
            &args[4],
        ))?)
    } else {
        None
    };
    Ok(Some(Command::Geodist { key, m1, m2, unit }))
}

/// The options GEORADIUS and GEORADIUSBYMEMBER share: everything after
/// the center, radius and unit.
struct GeoRadiusOpts {
    withcoord: bool,
    withdist: bool,
    withhash: bool,
    count: Option<usize>,
    any: bool,
    asc: Option<bool>,
    store: Option<Bytes>,
    storedist: Option<Bytes>,
}

/// A radius and its unit (`args[i]`, `args[i + 1]`).
fn geo_radius(args: &[Bytes], i: usize) -> Result<(f64, crate::geo::GeoUnit), String> {
    let radius = geo_float(&args[i])?;
    if radius < 0.0 {
        return Err("radius cannot be negative".to_string());
    }
    Ok((
        radius,
        crate::geo::GeoUnit::parse(&String::from_utf8_lossy(&args[i + 1]))?,
    ))
}

/// COUNT's argument at `args[*idx + 1]`, and a following ANY; leaves
/// `*idx` on the last argument taken.
fn geo_count(args: &[Bytes], idx: &mut usize, any: &mut bool) -> Result<usize, String> {
    if *idx + 1 >= args.len() {
        return Err(errors::SYNTAX.to_string());
    }
    *idx += 1;
    let c: usize = std::str::from_utf8(&args[*idx])
        .map_err(|_| errors::NOT_INTEGER)?
        .parse()
        .map_err(|_| errors::NOT_INTEGER)?;
    if c == 0 {
        return Err("COUNT must be > 0".to_string());
    }
    if *idx + 1 < args.len() && args[*idx + 1].eq_ignore_ascii_case(b"ANY") {
        *any = true;
        *idx += 1;
    }
    Ok(c)
}

/// Parses `args[start..]` as GEORADIUS / GEORADIUSBYMEMBER options; the
/// `_RO` forms (`read_only`) refuse STORE and STOREDIST.
fn parse_georadius_opts(
    args: &[Bytes],
    start: usize,
    read_only: bool,
) -> Result<GeoRadiusOpts, String> {
    let mut o = GeoRadiusOpts {
        withcoord: false,
        withdist: false,
        withhash: false,
        count: None,
        any: false,
        asc: None,
        store: None,
        storedist: None,
    };
    let mut idx = start;
    while idx < args.len() {
        let opt = UpperArg::new(&args[idx]);
        match opt.as_str() {
            "WITHCOORD" => o.withcoord = true,
            "WITHDIST" => o.withdist = true,
            "WITHHASH" => o.withhash = true,
            "ANY" => o.any = true,
            "ASC" => o.asc = Some(true),
            "DESC" => o.asc = Some(false),
            "COUNT" => o.count = Some(geo_count(args, &mut idx, &mut o.any)?),
            "STORE" | "STOREDIST" => {
                if read_only || idx + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                idx += 1;
                let target = Some(args[idx].clone());
                if opt == "STORE" {
                    o.store = target;
                } else {
                    o.storedist = target;
                }
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
        idx += 1;
    }
    if o.any && o.count.is_none() {
        return Err("the ANY argument requires COUNT argument".to_string());
    }
    if (o.store.is_some() || o.storedist.is_some()) && (o.withdist || o.withhash || o.withcoord) {
        return Err("STORE option in GEORADIUS is not compatible with WITHDIST, WITHHASH and WITHCOORD options".to_string());
    }
    Ok(o)
}

pub(in crate::resp) fn parse_georadius(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    let is_ro = args[0].eq_ignore_ascii_case(b"GEORADIUS_RO");
    arity_min(&args, 6, if is_ro { "georadius_ro" } else { "georadius" })?;
    let key = args[1].clone();
    let lon = geo_float(&args[2])?;
    let lat = geo_float(&args[3])?;
    if lon < crate::geo::GEO_LON_MIN
        || lon > crate::geo::GEO_LON_MAX
        || lat < crate::geo::GEO_LAT_MIN
        || lat > crate::geo::GEO_LAT_MAX
    {
        return Err(format!(
            "invalid longitude,latitude pair {:.6},{:.6}",
            lon, lat
        ));
    }
    let (radius, unit) = geo_radius(&args, 4)?;
    let o = parse_georadius_opts(&args, 6, is_ro)?;
    Ok(Some(Command::Georadius {
        key,
        lon,
        lat,
        radius,
        unit,
        withcoord: o.withcoord,
        withdist: o.withdist,
        withhash: o.withhash,
        count: o.count,
        any: o.any,
        asc: o.asc,
        store: o.store.map(Box::new),
        storedist: o.storedist.map(Box::new),
    }))
}

pub(in crate::resp) fn parse_georadiusbymember(
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    let is_ro = args[0].eq_ignore_ascii_case(b"GEORADIUSBYMEMBER_RO");
    arity_min(
        &args,
        5,
        if is_ro {
            "georadiusbymember_ro"
        } else {
            "georadiusbymember"
        },
    )?;
    let key = args[1].clone();
    let member = args[2].clone();
    let (radius, unit) = geo_radius(&args, 3)?;
    let o = parse_georadius_opts(&args, 5, is_ro)?;
    Ok(Some(Command::Georadiusbymember {
        key,
        member,
        radius,
        unit,
        withcoord: o.withcoord,
        withdist: o.withdist,
        withhash: o.withhash,
        count: o.count,
        any: o.any,
        asc: o.asc,
        store: o.store.map(Box::new),
        storedist: o.storedist.map(Box::new),
    }))
}

/// The options GEOSEARCH and GEOSEARCHSTORE share.
struct GeoSearchOpts {
    from_member: Option<Bytes>,
    from_lonlat: Option<(f64, f64)>,
    by_radius: Option<(f64, crate::geo::GeoUnit)>,
    by_box: Option<(f64, f64, crate::geo::GeoUnit)>,
    asc: Option<bool>,
    count: Option<usize>,
    any: bool,
}

fn geo_float(arg: &[u8]) -> Result<f64, String> {
    Ok(std::str::from_utf8(arg)
        .map_err(|_| errors::NOT_FLOAT)?
        .parse()
        .map_err(|_| errors::NOT_FLOAT)?)
}

/// Parses `args[start..]` as `cmd`'s (GEOSEARCH or GEOSEARCHSTORE) options.
/// `extra` sees each option the two don't share and returns whether it
/// took it.
fn parse_geosearch_opts(
    args: &[Bytes],
    start: usize,
    cmd: &str,
    mut extra: impl FnMut(&str) -> Result<bool, String>,
) -> Result<GeoSearchOpts, String> {
    let mut o = GeoSearchOpts {
        from_member: None,
        from_lonlat: None,
        by_radius: None,
        by_box: None,
        asc: None,
        count: None,
        any: false,
    };
    let mut idx = start;
    while idx < args.len() {
        let opt = UpperArg::new(&args[idx]);
        match opt.as_str() {
            "FROMMEMBER" => {
                if o.from_lonlat.is_some() || o.from_member.is_some() || idx + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                idx += 1;
                o.from_member = Some(args[idx].clone());
            }
            "FROMLONLAT" => {
                if o.from_member.is_some() || o.from_lonlat.is_some() || idx + 2 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let lon = geo_float(&args[idx + 1])?;
                let lat = geo_float(&args[idx + 2])?;
                if lon < crate::geo::GEO_LON_MIN
                    || lon > crate::geo::GEO_LON_MAX
                    || lat < crate::geo::GEO_LAT_MIN
                    || lat > crate::geo::GEO_LAT_MAX
                {
                    return Err(format!(
                        "invalid longitude,latitude pair {:.6},{:.6}",
                        lon, lat
                    ));
                }
                idx += 2;
                o.from_lonlat = Some((lon, lat));
            }
            "BYRADIUS" => {
                if o.by_box.is_some() || o.by_radius.is_some() || idx + 2 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                o.by_radius = Some(geo_radius(args, idx + 1)?);
                idx += 2;
            }
            "BYBOX" => {
                if o.by_radius.is_some() || o.by_box.is_some() || idx + 3 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let w = geo_float(&args[idx + 1])?;
                let h = geo_float(&args[idx + 2])?;
                if w < 0.0 || h < 0.0 {
                    return Err("height or width cannot be negative".to_string());
                }
                let u = crate::geo::GeoUnit::parse(&String::from_utf8_lossy(&args[idx + 3]))?;
                idx += 3;
                o.by_box = Some((w, h, u));
            }
            "ASC" => o.asc = Some(true),
            "DESC" => o.asc = Some(false),
            "ANY" => o.any = true,
            "COUNT" => o.count = Some(geo_count(args, &mut idx, &mut o.any)?),
            other => {
                if !extra(other)? {
                    return Err(errors::SYNTAX.to_string());
                }
            }
        }
        idx += 1;
    }
    if o.from_member.is_none() && o.from_lonlat.is_none() {
        return Err(format!(
            "exactly one of FROMMEMBER or FROMLONLAT can be specified for {cmd}"
        ));
    }
    if o.by_radius.is_none() && o.by_box.is_none() {
        return Err(format!(
            "exactly one of BYRADIUS and BYBOX can be specified for {cmd}"
        ));
    }
    if o.any && o.count.is_none() {
        return Err("the ANY argument requires COUNT argument".to_string());
    }
    Ok(o)
}

pub(in crate::resp) fn parse_geosearch(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "geosearch")?;
    let key = args[1].clone();
    let (mut withcoord, mut withdist, mut withhash) = (false, false, false);
    let o = parse_geosearch_opts(&args, 2, "GEOSEARCH", |opt| {
        match opt {
            "WITHCOORD" => withcoord = true,
            "WITHDIST" => withdist = true,
            "WITHHASH" => withhash = true,
            _ => return Ok(false),
        }
        Ok(true)
    })?;
    Ok(Some(Command::Geosearch {
        key,
        from_member: o.from_member.map(Box::new),
        from_lonlat: o.from_lonlat,
        by_radius: o.by_radius,
        by_box: o.by_box.map(Box::new),
        asc: o.asc,
        count: o.count,
        any: o.any,
        withcoord,
        withdist,
        withhash,
    }))
}

pub(in crate::resp) fn parse_geosearchstore(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 5, "geosearchstore")?;
    let dest = args[1].clone();
    let key = args[2].clone();
    let mut storedist = false;
    let o = parse_geosearch_opts(&args, 3, "GEOSEARCHSTORE", |opt| match opt {
        "STOREDIST" => {
            storedist = true;
            Ok(true)
        }
        "WITHCOORD" | "WITHDIST" | "WITHHASH" => Err(
            "GEOSEARCHSTORE is not compatible with WITHDIST, WITHHASH and WITHCOORD options"
                .to_string(),
        ),
        _ => Ok(false),
    })?;
    Ok(Some(Command::Geosearchstore {
        dest,
        key,
        from_member: o.from_member.map(Box::new),
        from_lonlat: o.from_lonlat.map(Box::new),
        by_radius: o.by_radius,
        by_box: o.by_box.map(Box::new),
        asc: o.asc,
        count: o.count,
        any: o.any,
        storedist,
    }))
}
