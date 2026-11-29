use crate::resp::*;

pub(in crate::resp) fn parse_geoadd(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 5, "geoadd")?;
    let key = args[1].clone();
    let mut nx = false;
    let mut xx = false;
    let mut ch = false;
    let mut idx = 2;
    while idx < args.len() {
        let opt = String::from_utf8_lossy(&args[idx]).to_uppercase();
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

pub(in crate::resp) fn parse_georadius(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    let is_ro = args[0].eq_ignore_ascii_case(b"GEORADIUS_RO");
    if args.len() < 6 {
        return Err(arity_error(if is_ro {
            "georadius_ro"
        } else {
            "georadius"
        }));
    }
    let key = args[1].clone();
    let lon: f64 = std::str::from_utf8(&args[2])
        .map_err(|_| errors::NOT_FLOAT)?
        .parse()
        .map_err(|_| errors::NOT_FLOAT)?;
    let lat: f64 = std::str::from_utf8(&args[3])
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
    let radius: f64 = std::str::from_utf8(&args[4])
        .map_err(|_| errors::NOT_FLOAT)?
        .parse()
        .map_err(|_| errors::NOT_FLOAT)?;
    if radius < 0.0 {
        return Err("radius cannot be negative".to_string());
    }
    let unit = crate::geo::GeoUnit::parse(&String::from_utf8_lossy(&args[5]))?;
    let mut withcoord = false;
    let mut withdist = false;
    let mut withhash = false;
    let mut any = false;
    let mut count = None;
    let mut asc = None;
    let mut store = None;
    let mut storedist = None;
    let mut idx = 6;
    while idx < args.len() {
        let opt = String::from_utf8_lossy(&args[idx]).to_uppercase();
        match opt.as_str() {
            "WITHCOORD" => withcoord = true,
            "WITHDIST" => withdist = true,
            "WITHHASH" => withhash = true,
            "ANY" => any = true,
            "ASC" => asc = Some(true),
            "DESC" => asc = Some(false),
            "COUNT" => {
                if idx + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                idx += 1;
                let c: usize = std::str::from_utf8(&args[idx])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                if c == 0 {
                    return Err("COUNT must be > 0".to_string());
                }
                count = Some(c);
                if idx + 1 < args.len() && args[idx + 1].eq_ignore_ascii_case(b"ANY") {
                    any = true;
                    idx += 1;
                }
            }
            "STORE" => {
                if is_ro || idx + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                idx += 1;
                store = Some(args[idx].clone());
            }
            "STOREDIST" => {
                if is_ro || idx + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                idx += 1;
                storedist = Some(args[idx].clone());
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
        idx += 1;
    }
    if any && count.is_none() {
        return Err("the ANY argument requires COUNT argument".to_string());
    }
    if (store.is_some() || storedist.is_some()) && (withdist || withhash || withcoord) {
        return Err("STORE option in GEORADIUS is not compatible with WITHDIST, WITHHASH and WITHCOORD options".to_string());
    }
    Ok(Some(Command::Georadius {
        key,
        lon,
        lat,
        radius,
        unit,
        withcoord,
        withdist,
        withhash,
        count,
        any,
        asc,
        store,
        storedist,
    }))
}

pub(in crate::resp) fn parse_georadiusbymember(
    args: Vec<Bytes>,
) -> Result<Option<Command>, String> {
    let is_ro = args[0].eq_ignore_ascii_case(b"GEORADIUSBYMEMBER_RO");
    if args.len() < 5 {
        return Err(format!(
            "wrong number of arguments for '{}' command",
            if is_ro {
                "georadiusbymember_ro"
            } else {
                "georadiusbymember"
            }
        ));
    }
    let key = args[1].clone();
    let member = args[2].clone();
    let radius: f64 = std::str::from_utf8(&args[3])
        .map_err(|_| errors::NOT_FLOAT)?
        .parse()
        .map_err(|_| errors::NOT_FLOAT)?;
    if radius < 0.0 {
        return Err("radius cannot be negative".to_string());
    }
    let unit = crate::geo::GeoUnit::parse(&String::from_utf8_lossy(&args[4]))?;
    let mut withcoord = false;
    let mut withdist = false;
    let mut withhash = false;
    let mut any = false;
    let mut count = None;
    let mut asc = None;
    let mut store = None;
    let mut storedist = None;
    let mut idx = 5;
    while idx < args.len() {
        let opt = String::from_utf8_lossy(&args[idx]).to_uppercase();
        match opt.as_str() {
            "WITHCOORD" => withcoord = true,
            "WITHDIST" => withdist = true,
            "WITHHASH" => withhash = true,
            "ANY" => any = true,
            "ASC" => asc = Some(true),
            "DESC" => asc = Some(false),
            "COUNT" => {
                if idx + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                idx += 1;
                let c: usize = std::str::from_utf8(&args[idx])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                if c == 0 {
                    return Err("COUNT must be > 0".to_string());
                }
                count = Some(c);
                if idx + 1 < args.len() && args[idx + 1].eq_ignore_ascii_case(b"ANY") {
                    any = true;
                    idx += 1;
                }
            }
            "STORE" => {
                if is_ro || idx + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                idx += 1;
                store = Some(args[idx].clone());
            }
            "STOREDIST" => {
                if is_ro || idx + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                idx += 1;
                storedist = Some(args[idx].clone());
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
        idx += 1;
    }
    if any && count.is_none() {
        return Err("the ANY argument requires COUNT argument".to_string());
    }
    if (store.is_some() || storedist.is_some()) && (withdist || withhash || withcoord) {
        return Err("STORE option in GEORADIUS is not compatible with WITHDIST, WITHHASH and WITHCOORD options".to_string());
    }
    Ok(Some(Command::Georadiusbymember {
        key,
        member,
        radius,
        unit,
        withcoord,
        withdist,
        withhash,
        count,
        any,
        asc,
        store,
        storedist,
    }))
}

pub(in crate::resp) fn parse_geosearch(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 4, "geosearch")?;
    let key = args[1].clone();
    let mut from_member = None;
    let mut from_lonlat = None;
    let mut by_radius = None;
    let mut by_box = None;
    let mut asc = None;
    let mut count = None;
    let mut any = false;
    let mut withcoord = false;
    let mut withdist = false;
    let mut withhash = false;
    let mut idx = 2;
    while idx < args.len() {
        let opt = String::from_utf8_lossy(&args[idx]).to_uppercase();
        match opt.as_str() {
            "FROMMEMBER" => {
                if from_lonlat.is_some() || from_member.is_some() || idx + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                idx += 1;
                from_member = Some(args[idx].clone());
            }
            "FROMLONLAT" => {
                if from_member.is_some() || from_lonlat.is_some() || idx + 2 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let lon: f64 = std::str::from_utf8(&args[idx + 1])
                    .map_err(|_| errors::NOT_FLOAT)?
                    .parse()
                    .map_err(|_| errors::NOT_FLOAT)?;
                let lat: f64 = std::str::from_utf8(&args[idx + 2])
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
                idx += 2;
                from_lonlat = Some((lon, lat));
            }
            "BYRADIUS" => {
                if by_box.is_some() || by_radius.is_some() || idx + 2 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let rad: f64 = std::str::from_utf8(&args[idx + 1])
                    .map_err(|_| errors::NOT_FLOAT)?
                    .parse()
                    .map_err(|_| errors::NOT_FLOAT)?;
                if rad < 0.0 {
                    return Err("radius cannot be negative".to_string());
                }
                let u = crate::geo::GeoUnit::parse(&String::from_utf8_lossy(&args[idx + 2]))?;
                idx += 2;
                by_radius = Some((rad, u));
            }
            "BYBOX" => {
                if by_radius.is_some() || by_box.is_some() || idx + 3 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let w: f64 = std::str::from_utf8(&args[idx + 1])
                    .map_err(|_| errors::NOT_FLOAT)?
                    .parse()
                    .map_err(|_| errors::NOT_FLOAT)?;
                let h: f64 = std::str::from_utf8(&args[idx + 2])
                    .map_err(|_| errors::NOT_FLOAT)?
                    .parse()
                    .map_err(|_| errors::NOT_FLOAT)?;
                if w < 0.0 || h < 0.0 {
                    return Err("height or width cannot be negative".to_string());
                }
                let u = crate::geo::GeoUnit::parse(&String::from_utf8_lossy(&args[idx + 3]))?;
                idx += 3;
                by_box = Some((w, h, u));
            }
            "ASC" => asc = Some(true),
            "DESC" => asc = Some(false),
            "ANY" => any = true,
            "COUNT" => {
                if idx + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                idx += 1;
                let c: usize = std::str::from_utf8(&args[idx])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                if c == 0 {
                    return Err("COUNT must be > 0".to_string());
                }
                count = Some(c);
                if idx + 1 < args.len() && args[idx + 1].eq_ignore_ascii_case(b"ANY") {
                    any = true;
                    idx += 1;
                }
            }
            "WITHCOORD" => withcoord = true,
            "WITHDIST" => withdist = true,
            "WITHHASH" => withhash = true,
            _ => return Err(errors::SYNTAX.to_string()),
        }
        idx += 1;
    }
    if from_member.is_none() && from_lonlat.is_none() {
        return Err(
            "exactly one of FROMMEMBER or FROMLONLAT can be specified for GEOSEARCH".to_string(),
        );
    }
    if by_radius.is_none() && by_box.is_none() {
        return Err("exactly one of BYRADIUS and BYBOX can be specified for GEOSEARCH".to_string());
    }
    if any && count.is_none() {
        return Err("the ANY argument requires COUNT argument".to_string());
    }
    Ok(Some(Command::Geosearch {
        key,
        from_member,
        from_lonlat,
        by_radius,
        by_box,
        asc,
        count,
        any,
        withcoord,
        withdist,
        withhash,
    }))
}

pub(in crate::resp) fn parse_geosearchstore(args: Vec<Bytes>) -> Result<Option<Command>, String> {
    arity_min(&args, 5, "geosearchstore")?;
    let dest = args[1].clone();
    let key = args[2].clone();
    let mut from_member = None;
    let mut from_lonlat = None;
    let mut by_radius = None;
    let mut by_box = None;
    let mut asc = None;
    let mut count = None;
    let mut any = false;
    let mut storedist = false;
    let mut idx = 3;
    while idx < args.len() {
        let opt = String::from_utf8_lossy(&args[idx]).to_uppercase();
        match opt.as_str() {
            "FROMMEMBER" => {
                if from_lonlat.is_some() || from_member.is_some() || idx + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                idx += 1;
                from_member = Some(args[idx].clone());
            }
            "FROMLONLAT" => {
                if from_member.is_some() || from_lonlat.is_some() || idx + 2 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let lon: f64 = std::str::from_utf8(&args[idx + 1])
                    .map_err(|_| errors::NOT_FLOAT)?
                    .parse()
                    .map_err(|_| errors::NOT_FLOAT)?;
                let lat: f64 = std::str::from_utf8(&args[idx + 2])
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
                idx += 2;
                from_lonlat = Some((lon, lat));
            }
            "BYRADIUS" => {
                if by_box.is_some() || by_radius.is_some() || idx + 2 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let rad: f64 = std::str::from_utf8(&args[idx + 1])
                    .map_err(|_| errors::NOT_FLOAT)?
                    .parse()
                    .map_err(|_| errors::NOT_FLOAT)?;
                if rad < 0.0 {
                    return Err("radius cannot be negative".to_string());
                }
                let u = crate::geo::GeoUnit::parse(&String::from_utf8_lossy(&args[idx + 2]))?;
                idx += 2;
                by_radius = Some((rad, u));
            }
            "BYBOX" => {
                if by_radius.is_some() || by_box.is_some() || idx + 3 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                let w: f64 = std::str::from_utf8(&args[idx + 1])
                    .map_err(|_| errors::NOT_FLOAT)?
                    .parse()
                    .map_err(|_| errors::NOT_FLOAT)?;
                let h: f64 = std::str::from_utf8(&args[idx + 2])
                    .map_err(|_| errors::NOT_FLOAT)?
                    .parse()
                    .map_err(|_| errors::NOT_FLOAT)?;
                if w < 0.0 || h < 0.0 {
                    return Err("height or width cannot be negative".to_string());
                }
                let u = crate::geo::GeoUnit::parse(&String::from_utf8_lossy(&args[idx + 3]))?;
                idx += 3;
                by_box = Some((w, h, u));
            }
            "ASC" => asc = Some(true),
            "DESC" => asc = Some(false),
            "ANY" => any = true,
            "COUNT" => {
                if idx + 1 >= args.len() {
                    return Err(errors::SYNTAX.to_string());
                }
                idx += 1;
                let c: usize = std::str::from_utf8(&args[idx])
                    .map_err(|_| errors::NOT_INTEGER)?
                    .parse()
                    .map_err(|_| errors::NOT_INTEGER)?;
                if c == 0 {
                    return Err("COUNT must be > 0".to_string());
                }
                count = Some(c);
                if idx + 1 < args.len() && args[idx + 1].eq_ignore_ascii_case(b"ANY") {
                    any = true;
                    idx += 1;
                }
            }
            "STOREDIST" => storedist = true,
            "WITHCOORD" | "WITHDIST" | "WITHHASH" => {
                return Err("GEOSEARCHSTORE is not compatible with WITHDIST, WITHHASH and WITHCOORD options".to_string());
            }
            _ => return Err(errors::SYNTAX.to_string()),
        }
        idx += 1;
    }
    if from_member.is_none() && from_lonlat.is_none() {
        return Err(
            "exactly one of FROMMEMBER or FROMLONLAT can be specified for GEOSEARCHSTORE"
                .to_string(),
        );
    }
    if by_radius.is_none() && by_box.is_none() {
        return Err(
            "exactly one of BYRADIUS and BYBOX can be specified for GEOSEARCHSTORE".to_string(),
        );
    }
    if any && count.is_none() {
        return Err("the ANY argument requires COUNT argument".to_string());
    }
    Ok(Some(Command::Geosearchstore {
        dest,
        key,
        from_member,
        from_lonlat,
        by_radius,
        by_box,
        asc,
        count,
        any,
        storedist,
    }))
}
