use async_trait::async_trait;
use hbb_common::{log, ResultType};
use sqlx::{
    sqlite::SqliteConnectOptions, ConnectOptions, Connection, Error as SqlxError, SqliteConnection,
};
use std::{ops::DerefMut, str::FromStr};
//use sqlx::postgres::PgPoolOptions;
//use sqlx::mysql::MySqlPoolOptions;

type Pool = deadpool::managed::Pool<DbPool>;

pub struct DbPool {
    url: String,
}

#[async_trait]
impl deadpool::managed::Manager for DbPool {
    type Type = SqliteConnection;
    type Error = SqlxError;
    async fn create(&self) -> Result<SqliteConnection, SqlxError> {
        let mut opt = SqliteConnectOptions::from_str(&self.url).unwrap();
        opt.log_statements(log::LevelFilter::Debug);
        SqliteConnection::connect_with(&opt).await
    }
    async fn recycle(
        &self,
        obj: &mut SqliteConnection,
    ) -> deadpool::managed::RecycleResult<SqlxError> {
        Ok(obj.ping().await?)
    }
}

#[derive(Clone)]
pub struct Database {
    pool: Pool,
}

#[derive(Default)]
pub struct Peer {
    pub guid: Vec<u8>,
    pub id: String,
    pub uuid: Vec<u8>,
    pub pk: Vec<u8>,
    pub user: Option<Vec<u8>>,
    pub info: String,
    pub status: Option<i64>,
}

impl Database {
    pub async fn new(url: &str) -> ResultType<Database> {
        if !std::path::Path::new(url).exists() {
            std::fs::File::create(url).ok();
        }
        let n: usize = crate::common::get_arg_or("MAX_DATABASE_CONNECTIONS", "1".to_owned())
            .parse()
            .unwrap_or(1);
        log::debug!("MAX_DATABASE_CONNECTIONS={}", n);
        let pool = Pool::new(
            DbPool {
                url: url.to_owned(),
            },
            n,
        );
        let _ = pool.get().await?; // test
        let db = Database { pool };
        db.create_tables().await?;
        db.create_subscription_table().await?;
        Ok(db)
    }

    async fn create_tables(&self) -> ResultType<()> {
        sqlx::query!(
            "
            create table if not exists peer (
                guid blob primary key not null,
                id varchar(100) not null,
                uuid blob not null,
                pk blob not null,
                created_at datetime not null default(current_timestamp),
                user blob,
                status tinyint,
                note varchar(300),
                info text not null
            ) without rowid;
            create unique index if not exists index_peer_id on peer (id);
            create index if not exists index_peer_user on peer (user);
            create index if not exists index_peer_created_at on peer (created_at);
            create index if not exists index_peer_status on peer (status);
        "
        )
        .execute(self.pool.get().await?.deref_mut())
        .await?;
        Ok(())
    }

    pub async fn get_peer(&self, id: &str) -> ResultType<Option<Peer>> {
        Ok(sqlx::query_as!(
            Peer,
            "select guid, id, uuid, pk, user, status, info from peer where id = ?",
            id
        )
        .fetch_optional(self.pool.get().await?.deref_mut())
        .await?)
    }

    pub async fn insert_peer(
        &self,
        id: &str,
        uuid: &[u8],
        pk: &[u8],
        info: &str,
    ) -> ResultType<Vec<u8>> {
        let guid = uuid::Uuid::new_v4().as_bytes().to_vec();
        sqlx::query!(
            "insert into peer(guid, id, uuid, pk, info) values(?, ?, ?, ?, ?)",
            guid,
            id,
            uuid,
            pk,
            info
        )
        .execute(self.pool.get().await?.deref_mut())
        .await?;
        Ok(guid)
    }

    pub async fn update_pk(
        &self,
        guid: &Vec<u8>,
        id: &str,
        pk: &[u8],
        info: &str,
    ) -> ResultType<()> {
        sqlx::query!(
            "update peer set id=?, pk=?, info=? where guid=?",
            id,
            pk,
            info,
            guid
        )
        .execute(self.pool.get().await?.deref_mut())
        .await?;
        Ok(())
    }

    // TtokTtok: paid subscriptions. Runtime queries (not query!) so the
    // compile-time schema in db_v2.sqlite3 does not need this table.
    pub async fn create_subscription_table(&self) -> ResultType<()> {
        sqlx::query(
            "create table if not exists subscription (
                id varchar(100) primary key not null,
                uuid blob,
                expires_at integer not null default 0,
                lifetime integer not null default 0,
                note varchar(300),
                updated_at datetime not null default(current_timestamp)
            )",
        )
        .execute(self.pool.get().await?.deref_mut())
        .await?;
        sqlx::query("create index if not exists index_subscription_uuid on subscription (uuid)")
            .execute(self.pool.get().await?.deref_mut())
            .await?;
        Ok(())
    }

    /// Subscription facts for a device, looked up by its ID, the same ID
    /// without the TtokTtok "t" prefix, and the device uuid behind either.
    /// Returns None when no peer with that ID was ever registered.
    pub async fn subscription_facts(&self, id: &str) -> ResultType<Option<SubscriptionFacts>> {
        let bare = id.strip_prefix('t').unwrap_or(id);
        let mut conn = self.pool.get().await?;
        let first_seen: Option<(Option<i64>,)> = sqlx::query_as(
            "select min(cast(strftime('%s', p2.created_at) as integer))
             from peer p1 join peer p2 on p2.uuid = p1.uuid
             where p1.id in (?, ?)",
        )
        .bind(id)
        .bind(bare)
        .fetch_optional(conn.deref_mut())
        .await?;
        let first_seen = match first_seen.and_then(|r| r.0) {
            Some(t) => t,
            None => return Ok(None),
        };
        let row: Option<(Option<i64>, Option<i64>)> = sqlx::query_as(
            "select max(lifetime), max(expires_at) from subscription
             where id in (?, ?)
                or uuid in (select uuid from peer where id in (?, ?))",
        )
        .bind(id)
        .bind(bare)
        .bind(id)
        .bind(bare)
        .fetch_optional(conn.deref_mut())
        .await?;
        let (lifetime, expires_at) = row.unwrap_or((None, None));
        Ok(Some(SubscriptionFacts {
            first_seen,
            lifetime: lifetime.unwrap_or(0) != 0,
            expires_at: expires_at.unwrap_or(0),
        }))
    }
}

pub struct SubscriptionFacts {
    /// Unix seconds when this device (uuid) first registered.
    pub first_seen: i64,
    pub lifetime: bool,
    /// Unix seconds; 0 when never paid.
    pub expires_at: i64,
}

#[cfg(test)]
mod tests {
    use hbb_common::tokio;
    #[test]
    fn test_insert() {
        insert();
    }

    #[tokio::main(flavor = "multi_thread")]
    async fn insert() {
        let db = super::Database::new("test.sqlite3").await.unwrap();
        let mut jobs = vec![];
        for i in 0..10000 {
            let cloned = db.clone();
            let id = i.to_string();
            let a = tokio::spawn(async move {
                let empty_vec = Vec::new();
                cloned
                    .insert_peer(&id, &empty_vec, &empty_vec, "")
                    .await
                    .unwrap();
            });
            jobs.push(a);
        }
        for i in 0..10000 {
            let cloned = db.clone();
            let id = i.to_string();
            let a = tokio::spawn(async move {
                cloned.get_peer(&id).await.unwrap();
            });
            jobs.push(a);
        }
        hbb_common::futures::future::join_all(jobs).await;
    }
}
