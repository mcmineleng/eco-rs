// 钱包持有关系 / 加入请求的 SQL 后端共用实现。
// 由 sqlite.rs / mysql.rs 通过宏实例化；$t 为存储结构体类型，$q 为 sqlx 数据库类型。
// SQLite 与 MySQL 都使用 `?` 占位符，因此无须按后端改写占位符。

macro_rules! impl_wallet_sql_sqlite {
    () => {
        impl_wallet_sql!(SqliteStorage, sqlx::Sqlite);
    };
}

macro_rules! impl_wallet_sql_mysql {
    ($t:ty) => {
        impl_wallet_sql!($t, sqlx::MySql);
    };
}

// ── 钱包 / 加入请求：SQL 后端（SQLite / MySQL）共用实现 ──────────
pub(crate) use impl_wallet_sql_mysql;
pub(crate) use impl_wallet_sql_sqlite;

macro_rules! impl_wallet_sql {
    ($t:ty, $q:ty) => {
        impl $t {
            async fn create_wallet(
                &self,
                wallet_id: Option<&str>,
                platform_uid: &str,
                is_default: bool,
            ) -> Result<WalletMembership, StorageError> {
                let mut conn = self.pool.acquire().await.map_err(map_db)?;
                let mut tx = conn.begin().await.map_err(map_db)?;
                let wid_owned: String;
                let wid = match wallet_id {
                    Some(v) if !v.trim().is_empty() => v.trim(),
                    _ => loop {
                        wid_owned = format!("w_{}", uuid::Uuid::new_v4().simple());
                        let candidate = &wid_owned[..18];
                        let cnt: i64 = sqlx::query_scalar(
                            "SELECT COUNT(*) FROM wallet_memberships WHERE wallet_id = ?",
                        )
                        .bind(candidate)
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(map_db)?;
                        if cnt == 0 {
                            break candidate;
                        }
                    },
                };
                let exists: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM wallet_memberships WHERE wallet_id = ? AND platform_uid = ?",
                )
                .bind(wid)
                .bind(platform_uid)
                .fetch_one(&mut *tx)
                .await
                .map_err(map_db)?;
                if exists > 0 {
                    return Err(StorageError::WalletExists(wid.to_string()));
                }
                let any: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM wallet_memberships WHERE platform_uid = ?",
                )
                .bind(platform_uid)
                .fetch_one(&mut *tx)
                .await
                .map_err(map_db)?;
                let make_default = is_default || any == 0;
                if make_default {
                    sqlx::query(
                        "UPDATE wallet_memberships SET is_default = 0 WHERE platform_uid = ?",
                    )
                    .bind(platform_uid)
                    .execute(&mut *tx)
                    .await
                    .map_err(map_db)?;
                }
                let created_at = crate::models::now_ts();
                sqlx::query(
                    "INSERT INTO wallet_memberships (wallet_id, platform_uid, is_default, created_at) VALUES (?, ?, ?, ?)",
                )
                .bind(wid)
                .bind(platform_uid)
                .bind(make_default as i64)
                .bind(created_at)
                .execute(&mut *tx)
                .await
                .map_err(map_db)?;
                tx.commit().await.map_err(map_db)?;
                Ok(WalletMembership {
                    wallet_id: wid.to_string(),
                    platform_uid: platform_uid.to_string(),
                    is_default: make_default,
                    created_at,
                })
            }

            async fn list_wallets(
                &self,
                platform_uid: &str,
            ) -> Result<Vec<WalletSummary>, StorageError> {
                let rows = sqlx::query(
                    "SELECT wallet_id, is_default, created_at FROM wallet_memberships WHERE platform_uid = ? ORDER BY is_default DESC, wallet_id ASC",
                )
                .bind(platform_uid)
                .fetch_all(&self.pool)
                .await
                .map_err(map_db)?;
                Ok(rows
                    .into_iter()
                    .map(|r: <$q as sqlx::Database>::Row| WalletSummary {
                        wallet_id: r.try_get("wallet_id").map_err(map_db).unwrap_or_default(),
                        is_default: r
                            .try_get::<i64, _>("is_default")
                            .map(|v| v != 0)
                            .unwrap_or(false),
                        created_at: r.try_get("created_at").map_err(map_db).unwrap_or(0),
                    })
                    .collect())
            }

            async fn get_default_wallet(
                &self,
                platform_uid: &str,
            ) -> Result<Option<String>, StorageError> {
                let v: Option<String> = sqlx::query_scalar(
                    "SELECT wallet_id FROM wallet_memberships WHERE platform_uid = ? ORDER BY is_default DESC, created_at ASC LIMIT 1",
                )
                .bind(platform_uid)
                .fetch_optional(&self.pool)
                .await
                .map_err(map_db)?;
                Ok(v)
            }

            async fn set_default_wallet(
                &self,
                platform_uid: &str,
                wallet_id: &str,
            ) -> Result<(), StorageError> {
                let mut conn = self.pool.acquire().await.map_err(map_db)?;
                let mut tx = conn.begin().await.map_err(map_db)?;
                let cnt: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM wallet_memberships WHERE wallet_id = ? AND platform_uid = ?",
                )
                .bind(wallet_id)
                .bind(platform_uid)
                .fetch_one(&mut *tx)
                .await
                .map_err(map_db)?;
                if cnt == 0 {
                    return Err(StorageError::NotWalletHolder {
                        puid: platform_uid.into(),
                        wallet_id: wallet_id.into(),
                    });
                }
                sqlx::query("UPDATE wallet_memberships SET is_default = 0 WHERE platform_uid = ?")
                    .bind(platform_uid)
                    .execute(&mut *tx)
                    .await
                    .map_err(map_db)?;
                sqlx::query(
                    "UPDATE wallet_memberships SET is_default = 1 WHERE wallet_id = ? AND platform_uid = ?",
                )
                .bind(wallet_id)
                .bind(platform_uid)
                .execute(&mut *tx)
                .await
                .map_err(map_db)?;
                tx.commit().await.map_err(map_db)?;
                Ok(())
            }

            async fn resolve_wallet(
                &self,
                platform_uid: &str,
                wallet_id: Option<&str>,
            ) -> Result<String, StorageError> {
                if let Some(w) = wallet_id.map(|v| v.trim()).filter(|v| !v.is_empty()) {
                    if !self.holds_wallet(platform_uid, w).await? {
                        return Err(StorageError::NotWalletHolder {
                            puid: platform_uid.into(),
                            wallet_id: w.into(),
                        });
                    }
                    return Ok(w.to_string());
                }
                self.get_default_wallet(platform_uid).await?.ok_or_else(|| {
                    StorageError::WalletNotFound(format!("no default wallet for {platform_uid}"))
                })
            }

            async fn holds_wallet(
                &self,
                platform_uid: &str,
                wallet_id: &str,
            ) -> Result<bool, StorageError> {
                let cnt: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM wallet_memberships WHERE wallet_id = ? AND platform_uid = ?",
                )
                .bind(wallet_id)
                .bind(platform_uid)
                .fetch_one(&self.pool)
                .await
                .map_err(map_db)?;
                Ok(cnt > 0)
            }

            async fn remove_wallet(
                &self,
                platform_uid: &str,
                wallet_id: &str,
            ) -> Result<RemoveWalletOutcome, StorageError> {
                let cnt: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM wallet_memberships WHERE wallet_id = ?",
                )
                .bind(wallet_id)
                .fetch_one(&self.pool)
                .await
                .map_err(map_db)?;
                if cnt <= 1 {
                    return Err(StorageError::LastWalletHolder(wallet_id.to_string()));
                }
                let d = sqlx::query(
                    "DELETE FROM wallet_memberships WHERE wallet_id = ? AND platform_uid = ?",
                )
                .bind(wallet_id)
                .bind(platform_uid)
                .execute(&self.pool)
                .await
                .map_err(map_db)?
                .rows_affected();
                if d == 0 {
                    return Err(StorageError::NotWalletHolder {
                        puid: platform_uid.into(),
                        wallet_id: wallet_id.into(),
                    });
                }
                // 若被删除的是唯一默认，补一个
                let def: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM wallet_memberships WHERE wallet_id = ? AND is_default = 1",
                )
                .bind(wallet_id)
                .fetch_one(&self.pool)
                .await
                .map_err(map_db)?;
                if def == 0 {
                    let uid: Option<String> = sqlx::query_scalar(
                        "SELECT platform_uid FROM wallet_memberships WHERE wallet_id = ? ORDER BY created_at ASC LIMIT 1",
                    )
                    .bind(wallet_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(map_db)?;
                    if let Some(u) = uid {
                        sqlx::query(
                            "UPDATE wallet_memberships SET is_default = 1 WHERE wallet_id = ? AND platform_uid = ?",
                        )
                        .bind(wallet_id)
                        .bind(&u)
                        .execute(&self.pool)
                        .await
                        .map_err(map_db)?;
                    }
                }
                Ok(RemoveWalletOutcome {
                    has_other_holders: cnt > 1,
                })
            }

            async fn wallet_holders(&self, wallet_id: &str) -> Result<Vec<String>, StorageError> {
                let rows: Vec<String> = sqlx::query_scalar(
                    "SELECT platform_uid FROM wallet_memberships WHERE wallet_id = ?",
                )
                .bind(wallet_id)
                .fetch_all(&self.pool)
                .await
                .map_err(map_db)?;
                Ok(rows)
            }

            async fn save_join_request(&self, req: WalletJoinRequest) -> Result<(), StorageError> {
                let data = req.data.map(|v| v.to_string());
                // SQLite 用 INSERT OR REPLACE；MySQL 用等价的 ON DUPLICATE KEY UPDATE。
                #[cfg(feature = "mysql")]
                let sql = "INSERT INTO wallet_join_requests (code, platform_uid, created_at, expires_at, claimed, responder_puid, responder_platform_id, wallet_id, username, nickname, data) VALUES (?,?,?,?,?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE platform_uid = VALUES(platform_uid), created_at = VALUES(created_at), expires_at = VALUES(expires_at), claimed = VALUES(claimed), responder_puid = VALUES(responder_puid), responder_platform_id = VALUES(responder_platform_id), wallet_id = VALUES(wallet_id), username = VALUES(username), nickname = VALUES(nickname), data = VALUES(data)";
                #[cfg(not(feature = "mysql"))]
                let sql = "INSERT OR REPLACE INTO wallet_join_requests (code, platform_uid, created_at, expires_at, claimed, responder_puid, responder_platform_id, wallet_id, username, nickname, data) VALUES (?,?,?,?,?,?,?,?,?,?,?)";
                sqlx::query(sql)
                    .bind(req.code)
                    .bind(req.platform_uid)
                    .bind(req.created_at)
                    .bind(req.expires_at)
                    .bind(req.claimed as i64)
                    .bind(req.responder_puid)
                    .bind(req.responder_platform_id)
                    .bind(req.wallet_id)
                    .bind(req.username)
                    .bind(req.nickname)
                    .bind(data)
                    .execute(&self.pool)
                    .await
                    .map_err(map_db)?;
                Ok(())
            }

            async fn get_join_request(
                &self,
                code: &str,
            ) -> Result<Option<WalletJoinRequest>, StorageError> {
                let row = sqlx::query(
                    "SELECT code, platform_uid, created_at, expires_at, claimed, responder_puid, responder_platform_id, wallet_id, username, nickname, data FROM wallet_join_requests WHERE code = ?",
                )
                .bind(code)
                .fetch_optional(&self.pool)
                .await
                .map_err(map_db)?;
                Ok(row
                    .map(|r: <$q as sqlx::Database>::Row| row_to_join_request::<$q>(&r).unwrap_or(None))
                    .flatten())
            }

            async fn claim_join_request(
                &self,
                code: &str,
                rpuid: &str,
                rpid: &str,
                wid: &str,
                username: Option<String>,
                nickname: Option<String>,
                data: Option<Value>,
            ) -> Result<WalletJoinRequest, StorageError> {
                let mut conn = self.pool.acquire().await.map_err(map_db)?;
                let mut tx = conn.begin().await.map_err(map_db)?;
                let row = sqlx::query(
                    "SELECT code, platform_uid, created_at, expires_at, claimed, responder_puid, responder_platform_id, wallet_id, username, nickname, data FROM wallet_join_requests WHERE code = ?",
                )
                .bind(code)
                .fetch_optional(&mut *tx)
                .await
                .map_err(map_db)?
                .ok_or_else(|| StorageError::InvalidOperation(format!("join code not found: {code}")))?;
                let req = row_to_join_request::<$q>(&row)?
                    .ok_or_else(|| StorageError::InvalidOperation("bad join row".into()))?;
                if req.claimed {
                    return Err(StorageError::InvalidOperation(
                        "join request already claimed".into(),
                    ));
                }
                if req.expires_at < crate::models::now_ts() {
                    return Err(StorageError::InvalidOperation("join code expired".into()));
                }
                let d = data.as_ref().map(|v| v.to_string());
                sqlx::query(
                    "UPDATE wallet_join_requests SET claimed = 1, responder_puid = ?, responder_platform_id = ?, wallet_id = ?, username = ?, nickname = ?, data = ? WHERE code = ?",
                )
                .bind(rpuid)
                .bind(rpid)
                .bind(wid)
                .bind(&username)
                .bind(&nickname)
                .bind(d)
                .bind(code)
                .execute(&mut *tx)
                .await
                .map_err(map_db)?;
                tx.commit().await.map_err(map_db)?;
                Ok(WalletJoinRequest {
                    claimed: true,
                    responder_puid: Some(rpuid.into()),
                    responder_platform_id: Some(rpid.into()),
                    wallet_id: Some(wid.into()),
                    username,
                    nickname,
                    data,
                    ..req
                })
            }

            async fn purge_expired_join_requests(
                &self,
                now_ts: i64,
            ) -> Result<u64, StorageError> {
                let d = sqlx::query("DELETE FROM wallet_join_requests WHERE expires_at < ?")
                    .bind(now_ts)
                    .execute(&self.pool)
                    .await
                    .map_err(map_db)?
                    .rows_affected();
                Ok(d)
            }
        }
    };
}

pub(crate) fn row_to_join_request<R: sqlx::Row>(
    r: &R,
) -> Result<Option<WalletJoinRequest>, StorageError> {
    let data: Option<String> = r.try_get("data").ok().flatten();
    Ok(Some(WalletJoinRequest {
        code: r.try_get("code").map_err(map_db)?,
        platform_uid: r.try_get("platform_uid").map_err(map_db)?,
        created_at: r.try_get("created_at").map_err(map_db)?,
        expires_at: r.try_get("expires_at").map_err(map_db)?,
        claimed: r.try_get::<i64, _>("claimed").map(|v| v != 0).map_err(map_db)?,
        responder_puid: r.try_get("responder_puid").ok().flatten(),
        responder_platform_id: r.try_get("responder_platform_id").ok().flatten(),
        wallet_id: r.try_get("wallet_id").ok().flatten(),
        username: r.try_get("username").ok().flatten(),
        nickname: r.try_get("nickname").ok().flatten(),
        data: data.map(|s| serde_json::from_str(&s)).transpose()?,
    }))
}
