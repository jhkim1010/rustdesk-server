// TtokTtok: allow connections only to devices with an active subscription,
// a lifetime grant, or a free trial that is still running.
//
// SUB_MODE      off (default) | log | enforce
// SUB_TRIAL_DAYS  free trial per device uuid, default 30
// SUB_MESSAGE   text shown to the connecting side; {id} is replaced by the ID
use crate::common::{get_arg, get_arg_or, now};
use crate::database::Database;
use hbb_common::{log, tokio::sync::Mutex};
use std::{collections::HashMap, time::Duration, time::Instant};

const ALLOW_CACHE: Duration = Duration::from_secs(300);
const DENY_CACHE: Duration = Duration::from_secs(20);
const DEFAULT_MESSAGE: &str = "La suscripción de TtokTtok de este equipo ({id}) venció. \
Renovar: https://pay.coolsistema.com/?id={id} / 이 컴퓨터({id})의 똑똑 구독이 만료되었습니다.";

lazy_static::lazy_static! {
    static ref CACHE: Mutex<HashMap<String, (bool, Instant)>> = Default::default();
}

#[derive(PartialEq)]
enum Mode {
    Off,
    Log,
    Enforce,
}

fn mode() -> Mode {
    match get_arg("SUB_MODE").to_lowercase().as_str() {
        "enforce" => Mode::Enforce,
        "log" => Mode::Log,
        _ => Mode::Off,
    }
}

async fn allowed(db: &Database, id: &str) -> bool {
    if let Some((ok, at)) = CACHE.lock().await.get(id) {
        let ttl = if *ok { ALLOW_CACHE } else { DENY_CACHE };
        if at.elapsed() < ttl {
            return *ok;
        }
    }
    let ok = match db.subscription_facts(id).await {
        // Unknown ID: the normal ID_NOT_EXIST / OFFLINE handling applies.
        Ok(None) => true,
        Ok(Some(f)) => {
            let trial_days: i64 = get_arg_or("SUB_TRIAL_DAYS", "30".to_owned())
                .parse()
                .unwrap_or(30);
            let now = now() as i64;
            f.lifetime || f.expires_at > now || now < f.first_seen + trial_days * 86_400
        }
        Err(err) => {
            // Fail open: a database problem must not cut off paying users.
            log::warn!("subscription check failed for {id}: {err}");
            return true;
        }
    };
    CACHE.lock().await.insert(id.to_owned(), (ok, Instant::now()));
    ok
}

/// Some(message) when a connection to `id` must be refused.
pub async fn refusal(db: &Database, id: &str) -> Option<String> {
    let m = mode();
    if m == Mode::Off || allowed(db, id).await {
        return None;
    }
    if m == Mode::Log {
        log::info!("SUB would block connection to {id} (log mode)");
        return None;
    }
    log::info!("SUB blocked connection to {id}");
    let text = get_arg_or("SUB_MESSAGE", DEFAULT_MESSAGE.to_owned());
    Some(text.replace("{id}", id))
}
