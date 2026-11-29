//! `execute_local_command` for this command group.

use super::*;

/// GEOSPATIAL COMMANDS
pub(super) fn exec_geoadd(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Geoadd {
        key,
        items,
        nx,
        xx,
        ch,
    } = cmd
    else {
        unreachable!()
    };
    let mut elements = Vec::with_capacity(items.len());
    for (lon, lat, member) in items {
        match crate::geo::encode_geohash(*lon, *lat) {
            Ok(hash) => {
                elements.push((hash as f64, member.clone()));
            }
            Err(e) => {
                out.extend_from_slice(format!("-{}\r\n", e).as_bytes());
                return false;
            }
        }
    }
    let flags = crate::table::ZAddFlags {
        nx: *nx,
        xx: *xx,
        ch: *ch,
        gt: false,
        lt: false,
        incr: false,
    };
    match db.zadd(key.clone(), elements, flags) {
        Ok((added, _)) => {
            changelog.record(cmd);
            write_resp_integer(out, added as i64);
        }
        Err(err) => {
            write_resp_err(out, err);
        }
    }
    false
}

pub(super) fn exec_geodist(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Geodist { key, m1, m2, unit } = cmd else {
        unreachable!()
    };
    let t = db.type_of(key);
    if t != "none" && t != "zset" {
        out.extend_from_slice(errors::WRONGTYPE_REPLY);
        return false;
    }
    let s1 = db.zscore(key, m1);
    let s2 = db.zscore(key, m2);
    match (s1, s2) {
        (Ok(Some(sc1)), Ok(Some(sc2))) => {
            let (lon1, lat1) = crate::geo::decode_geohash(sc1 as u64);
            let (lon2, lat2) = crate::geo::decode_geohash(sc2 as u64);
            let mut dist = crate::geo::haversine_distance(lon1, lat1, lon2, lat2);
            if let Some(u) = unit {
                dist = u.from_meters(dist);
            }
            let s = format!("{:.4}", dist);
            write_resp_bulk(out, s.as_bytes());
        }
        _ => {
            write_resp_null(out);
        }
    }
    false
}

pub(super) fn exec_geopos(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Geopos { key, members } = cmd else {
        unreachable!()
    };
    let t = db.type_of(key);
    if t != "none" && t != "zset" {
        out.extend_from_slice(errors::WRONGTYPE_REPLY);
        return false;
    }
    out.extend_from_slice(format!("*{}\r\n", members.len()).as_bytes());
    for m in members {
        match db.zscore(key, m) {
            Ok(Some(score)) => {
                let (lon, lat) = crate::geo::decode_geohash(score as u64);
                out.extend_from_slice(b"*2\r\n");
                write_resp_double_text(out, &format!("{}", lon));
                write_resp_double_text(out, &format!("{}", lat));
            }
            _ => {
                write_resp_null_array(out);
            }
        }
    }
    false
}

pub(super) fn exec_geohash(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Geohash { key, members } = cmd else {
        unreachable!()
    };
    let t = db.type_of(key);
    if t != "none" && t != "zset" {
        out.extend_from_slice(errors::WRONGTYPE_REPLY);
        return false;
    }
    out.extend_from_slice(format!("*{}\r\n", members.len()).as_bytes());
    for m in members {
        match db.zscore(key, m) {
            Ok(Some(score)) => {
                let b32 = crate::geo::geohash_to_base32(score as u64);
                write_resp_bulk(out, b32.as_bytes());
            }
            _ => {
                write_resp_null(out);
            }
        }
    }
    false
}

pub(super) fn exec_georadius(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Georadius {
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
    } = cmd
    else {
        unreachable!()
    };
    let key_type = db.type_of(key);
    if key_type != "none" && key_type != "zset" {
        out.extend_from_slice(errors::WRONGTYPE_REPLY);
        return false;
    }
    let storekey = store.as_ref().or(storedist.as_ref());
    let is_storedist = storedist.is_some();
    if key_type == "none" {
        if let Some(store_dest) = storekey {
            if db.del(store_dest) {
                changelog.record(&Command::Del(smallvec::smallvec![store_dest.clone()]));
            }
            write_resp_integer(out, 0);
            return true;
        }
        out.extend_from_slice(b"*0\r\n");
        return false;
    }
    let radius_m = unit.to_meters(*radius);
    let shape = crate::geo::GeoSearchShape::Radius { radius_m };
    let results = crate::geo::execute_geo_query(
        db, key, *lon, *lat, shape, *unit, *withdist, *withhash, *withcoord, *count, *any, *asc,
    );
    let has_options = *withcoord || *withdist || *withhash;
    if let Some(store_dest) = storekey {
        let prev_kind = db.type_of(store_dest.as_ref());
        if results.is_empty() {
            if db.del(store_dest) {
                changelog.record(&Command::Del(smallvec::smallvec![store_dest.clone()]));
            }
            if prev_kind != "none" {
                notify_keyspace_event(NOTIFY_GENERIC, "del", store_dest.as_ref());
            }
            write_resp_integer(out, 0);
        } else {
            if db.del(store_dest) {
                changelog.record(&Command::Del(smallvec::smallvec![store_dest.clone()]));
            }
            let mut zset_elements = Vec::with_capacity(results.len());
            for item in &results {
                let sc = if is_storedist {
                    unit.from_meters(item.dist_m)
                } else {
                    item.score as f64
                };
                zset_elements.push((sc, item.member.clone()));
            }
            let zadd = Command::Zadd {
                key: store_dest.clone(),
                elements: zset_elements.iter().cloned().collect(),
                flags: crate::table::ZAddFlags::default(),
            };
            let _ = db.zadd(
                store_dest.clone(),
                zset_elements,
                crate::table::ZAddFlags::default(),
            );
            changelog.record(&zadd);
            notify_set_key_events_local(prev_kind, "zset", store_dest.as_ref());
            write_resp_integer(out, results.len() as i64);
        }
        // Propagated above as its effect (DEL, ZADD): GEORADIUS
        // itself has no serializer and is read-only in Redis 6.2+.
    } else {
        crate::geo::format_geo_results(out, &results, has_options);
    }
    false
}

pub(super) fn exec_georadiusbymember(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Georadiusbymember {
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
    } = cmd
    else {
        unreachable!()
    };
    let key_type = db.type_of(key);
    if key_type != "none" && key_type != "zset" {
        out.extend_from_slice(errors::WRONGTYPE_REPLY);
        return false;
    }
    let storekey = store.as_ref().or(storedist.as_ref());
    let is_storedist = storedist.is_some();
    if key_type == "none" {
        if let Some(store_dest) = storekey {
            if db.del(store_dest) {
                changelog.record(&Command::Del(smallvec::smallvec![store_dest.clone()]));
            }
            write_resp_integer(out, 0);
            return true;
        }
        out.extend_from_slice(b"*0\r\n");
        return false;
    }
    let center = match db.zscore(key, member) {
        Ok(Some(score)) => crate::geo::decode_geohash(score as u64),
        _ => {
            out.extend_from_slice(b"-ERR could not decode requested zset member\r\n");
            return false;
        }
    };
    let radius_m = unit.to_meters(*radius);
    let shape = crate::geo::GeoSearchShape::Radius { radius_m };
    let results = crate::geo::execute_geo_query(
        db, key, center.0, center.1, shape, *unit, *withdist, *withhash, *withcoord, *count, *any,
        *asc,
    );
    let has_options = *withcoord || *withdist || *withhash;
    if let Some(store_dest) = storekey {
        let prev_kind = db.type_of(store_dest.as_ref());
        if results.is_empty() {
            if db.del(store_dest) {
                changelog.record(&Command::Del(smallvec::smallvec![store_dest.clone()]));
            }
            if prev_kind != "none" {
                notify_keyspace_event(NOTIFY_GENERIC, "del", store_dest.as_ref());
            }
            write_resp_integer(out, 0);
        } else {
            if db.del(store_dest) {
                changelog.record(&Command::Del(smallvec::smallvec![store_dest.clone()]));
            }
            let mut zset_elements = Vec::with_capacity(results.len());
            for item in &results {
                let sc = if is_storedist {
                    unit.from_meters(item.dist_m)
                } else {
                    item.score as f64
                };
                zset_elements.push((sc, item.member.clone()));
            }
            let zadd = Command::Zadd {
                key: store_dest.clone(),
                elements: zset_elements.iter().cloned().collect(),
                flags: crate::table::ZAddFlags::default(),
            };
            let _ = db.zadd(
                store_dest.clone(),
                zset_elements,
                crate::table::ZAddFlags::default(),
            );
            changelog.record(&zadd);
            notify_set_key_events_local(prev_kind, "zset", store_dest.as_ref());
            write_resp_integer(out, results.len() as i64);
        }
        // Propagated above as its effect (DEL, ZADD): GEORADIUS
        // itself has no serializer and is read-only in Redis 6.2+.
    } else {
        crate::geo::format_geo_results(out, &results, has_options);
    }
    false
}

pub(super) fn exec_geosearch(cmd: &Command, db: &mut ShardDb, out: &mut Vec<u8>) -> bool {
    let Command::Geosearch {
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
    } = cmd
    else {
        unreachable!()
    };
    let key_type = db.type_of(key);
    if key_type != "none" && key_type != "zset" {
        out.extend_from_slice(errors::WRONGTYPE_REPLY);
        return false;
    }
    if key_type == "none" {
        out.extend_from_slice(b"*0\r\n");
        return false;
    }
    let center_opt = if let Some((lon, lat)) = from_lonlat {
        Some((*lon, *lat))
    } else if let Some(m) = from_member {
        match db.zscore(key, m) {
            Ok(Some(score)) => Some(crate::geo::decode_geohash(score as u64)),
            _ => None,
        }
    } else {
        None
    };
    let (center_lon, center_lat) = match center_opt {
        Some(c) => c,
        None => {
            out.extend_from_slice(b"-ERR could not decode requested zset member\r\n");
            return false;
        }
    };
    let (shape, unit) = if let Some((rad, u)) = by_radius {
        (
            crate::geo::GeoSearchShape::Radius {
                radius_m: u.to_meters(*rad),
            },
            *u,
        )
    } else if let Some((w, h, u)) = by_box {
        (
            crate::geo::GeoSearchShape::Box {
                width_m: u.to_meters(*w),
                height_m: u.to_meters(*h),
            },
            *u,
        )
    } else {
        (
            crate::geo::GeoSearchShape::Radius { radius_m: 0.0 },
            crate::geo::GeoUnit::Meters,
        )
    };
    let results = crate::geo::execute_geo_query(
        db, key, center_lon, center_lat, shape, unit, *withdist, *withhash, *withcoord, *count,
        *any, *asc,
    );
    let has_options = *withcoord || *withdist || *withhash;
    crate::geo::format_geo_results(out, &results, has_options);
    false
}

pub(super) fn exec_geosearchstore(
    cmd: &Command,
    db: &mut ShardDb,
    out: &mut Vec<u8>,
    changelog: ChangeLog<'_>,
) -> bool {
    let Command::Geosearchstore {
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
    } = cmd
    else {
        unreachable!()
    };
    let key_type = db.type_of(key);
    if key_type != "none" && key_type != "zset" {
        out.extend_from_slice(errors::WRONGTYPE_REPLY);
        return false;
    }
    if key_type == "none" {
        if db.del(dest) {
            changelog.record(&Command::Del(smallvec::smallvec![dest.clone()]));
        }
        write_resp_integer(out, 0);
        return true;
    }
    let center_opt = if let Some((lon, lat)) = from_lonlat {
        Some((*lon, *lat))
    } else if let Some(m) = from_member {
        match db.zscore(key, m) {
            Ok(Some(score)) => Some(crate::geo::decode_geohash(score as u64)),
            _ => None,
        }
    } else {
        None
    };
    let (center_lon, center_lat) = match center_opt {
        Some(c) => c,
        None => {
            out.extend_from_slice(b"-ERR could not decode requested zset member\r\n");
            return false;
        }
    };
    let (shape, unit) = if let Some((rad, u)) = by_radius {
        (
            crate::geo::GeoSearchShape::Radius {
                radius_m: u.to_meters(*rad),
            },
            *u,
        )
    } else if let Some((w, h, u)) = by_box {
        (
            crate::geo::GeoSearchShape::Box {
                width_m: u.to_meters(*w),
                height_m: u.to_meters(*h),
            },
            *u,
        )
    } else {
        (
            crate::geo::GeoSearchShape::Radius { radius_m: 0.0 },
            crate::geo::GeoUnit::Meters,
        )
    };
    let results = crate::geo::execute_geo_query(
        db, key, center_lon, center_lat, shape, unit, false, false, false, *count, *any, *asc,
    );
    let prev_kind = db.type_of(dest.as_ref());
    if results.is_empty() {
        db.del(dest);
        if prev_kind != "none" {
            notify_keyspace_event(NOTIFY_GENERIC, "del", dest.as_ref());
        }
        write_resp_integer(out, 0);
    } else {
        db.del(dest);
        let mut zset_elements = Vec::with_capacity(results.len());
        for item in &results {
            let sc = if *storedist {
                unit.from_meters(item.dist_m)
            } else {
                item.score as f64
            };
            zset_elements.push((sc, item.member.clone()));
        }
        let _ = db.zadd(
            dest.clone(),
            zset_elements,
            crate::table::ZAddFlags::default(),
        );
        notify_set_key_events_local(prev_kind, "zset", dest.as_ref());
        write_resp_integer(out, results.len() as i64);
    }
    changelog.record(cmd);
    false
}
