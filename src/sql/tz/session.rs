use super::*;

/// The session zone name as last set (default `UTC`).
pub fn current_zone_name() -> String {
    SESSION_ZONE_NAME.with(|z| z.borrow().clone())
}

/// The session zone.
pub fn current_zone() -> Zone {
    if let Some(zone) = SESSION_ZONE_VALUE.with(|v| v.borrow().clone()) {
        return zone;
    }
    // Cache the parse keyed by the name's hash so the hot path stays
    // cheap; `Zone` is a cheap clone (Arc for POSIX specs).
    let name = current_zone_name();
    let key = name
        .bytes()
        .fold(0u64, |a, b| a.wrapping_mul(131).wrapping_add(u64::from(b)));
    if let Some(zone) = SESSION_ZONE_CACHE.with(|c| {
        c.borrow()
            .as_ref()
            .and_then(|(zone, k)| (*k == key).then(|| zone.clone()))
    }) {
        return zone;
    }
    let zone = parse_zone(&name).unwrap_or_else(|_| Zone::utc());
    SESSION_ZONE_CACHE.with(|c| *c.borrow_mut() = Some((zone.clone(), key)));
    SESSION_ZONE_VALUE.with(|v| *v.borrow_mut() = Some(zone.clone()));
    zone
}

/// Set the session zone (validating first). Used by the embedded
/// `SET TIME ZONE` statement handling.
pub fn set_current_zone(name: &str) -> Result<()> {
    // Store the canonical name so SHOW echoes PG-style spelling
    // (`asia/kolkata` → `Asia/Kolkata`, `+05` → `+05`).
    let zone = parse_zone(name)?;
    let canonical = canonical_zone_name(zone.clone());
    SESSION_ZONE_NAME.with(|z| *z.borrow_mut() = canonical);
    SESSION_ZONE_CACHE.with(|c| *c.borrow_mut() = None);
    SESSION_ZONE_VALUE.with(|v| *v.borrow_mut() = Some(zone));
    Ok(())
}

/// RAII guard entering a session zone on this thread (the pgwire
/// server wraps each blocking engine call in it).
pub struct ZoneGuard {
    pub(super) prev: Option<String>,
    prev_value: Option<Zone>,
}

impl Drop for ZoneGuard {
    fn drop(&mut self) {
        let Some(prev) = self.prev.take() else {
            return;
        };
        SESSION_ZONE_NAME.with(|z| *z.borrow_mut() = prev);
        SESSION_ZONE_CACHE.with(|c| *c.borrow_mut() = None);
        SESSION_ZONE_VALUE.with(|v| *v.borrow_mut() = self.prev_value.take());
    }
}

/// Enter `name` as the session zone on this thread until drop.
pub fn enter_zone(name: &str) -> ZoneGuard {
    let prev =
        SESSION_ZONE_NAME.with(|z| std::mem::replace(&mut *z.borrow_mut(), name.to_string()));
    let prev_value = SESSION_ZONE_VALUE.with(|v| v.borrow_mut().take());
    SESSION_ZONE_CACHE.with(|c| *c.borrow_mut() = None);
    SESSION_ZONE_VALUE.with(|v| *v.borrow_mut() = parse_zone(name).ok());
    ZoneGuard {
        prev: Some(prev),
        prev_value,
    }
}

/// Enter an already-parsed [`Zone`] on this thread until drop.
/// Parallel (rayon) task closures capture the query's zone at
/// dispatch time and enter it like this, because pool threads do
/// not inherit the dispatching thread's thread-local session zone
/// (multi-partition scans silently fell back to UTC otherwise).
/// No-op (and allocation-free) when this thread already has the
/// zone entered, which is the common case for back-to-back tasks
/// of one query on one pool thread.
pub fn enter_zone_value(zone: &Zone) -> ZoneGuard {
    if SESSION_ZONE_VALUE.with(|v| v.borrow().as_ref() == Some(zone)) {
        return ZoneGuard {
            prev: None,
            prev_value: None,
        };
    }
    enter_zone(&canonical_zone_name(zone.clone()))
}
