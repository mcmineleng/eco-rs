// 钱包持有关系 / 加入请求的 SQL 后端共用实现。
//
// 这里只做一件事：把「在两个 SQL 后端之间完全一致的方法体」用宏展开成
// 具体 impl。SQL 文本相同、调用方式相同，差异只在存储结构体类型与
// 具体的 Row 类型，因此用 $t（存储结构体）与 $q（sqlx 数据库标记）参数化。
//
// 注意：本文件被 storage/mod.rs 用 include!() 内联，作用域里没有 use 导入，
// 所有外部名字都必须写完整路径。另外不要在这里写泛型行映射函数
// （fn f<R: ::sqlx::Row>）——sqlx 的 ColumnIndex / Decode 关联类型在泛型
// 上下文无法单态化，会引发一片 E0277。行映射由各后端自己写具体函数。

macro_rules! __impl_wallet_sql_sqlite {
    () => {
        __impl_wallet_sql_body!(
            crate::storage::sqlite::SqliteStorage,
            ::sqlx::Sqlite,
            crate::storage::sqlite::map_db
        );
    };
}

macro_rules! __impl_wallet_sql_mysql {
    () => {
        __impl_wallet_sql_body!(
            crate::storage::mysql::MySqlStorage,
            ::sqlx::MySql,
            crate::storage::mysql::map_db
        );
    };
}

macro_rules! __wallet_sql_body {
    ($t:ty, $q:ty, $mapdb:path) => {
        impl $t {
            async fn create_wallet(
                &self,
                wallet_id: Option<&str>,
                platform_uid: &str,
                is_default: bool,
            ) -> Result<crate::storage::WalletMembership, crate::storage::StorageError> {
                let mut conn = self.pool.acquire().await.map_err($mapdb)?;
                let mut tx = conn.begin().await.map_err($mapdb)?;
                let wid_owned: String;
                let wid = match wallet_id {
                    Some(v) if !v.trim().is_empty() => v.trim(),
                    _ => loop {
                        wid_owned = format!("w_{}", &uuid::Uuid::new_v4().simple()[..12]);
                        let cnt: i64 = ::sqlx::query_scalar(
                            "SELECT COUNT(*) FROM wallet_memberships WHERE wallet_id = ?",
                        )
                        .bind(&wid_owned)
                        .fetch_one(&mut *tx)
                        .await
                        .map_err($mapdb)?;
                        if cnt == 0 {
                            break wid_owned.as_str();
                        }
                    },
                };
                let exists: i64 = ::sqlx::query_scalar(
                    "SELECT COUNT(*) FROM wallet_memberships WHERE wallet_id = ? AND platform_uid = ?",
                )
                .bind(wid)
                .bind(platform_uid)
                .fetch_one(&mut *tx)
                .await
                .map_err($mapdb)?;
                if exists > 0 {
                    return Err(crate::storage::StorageError::WalletExists(wid.to_string()));
                }
                let any: i64 = ::sqlx::query_scalar(
                    "SELECT COUNT(*) FROM wallet_memberships WHERE platform_uid = ?",
                )
                .bind(platform_uid)
                .fetch_one(&mut *tx)
                .await
                .map_err($mapdb)?;
                let make_default = is_default || any == 0;
                if make_default {
                    ::sqlx::query("UPDATE wallet_memberships SET is_default = 0 WHERE platform_uid = ?")
                        .bind(platform_uid)
                        .execute(&mut *tx)
                        .await
                        .map_err($mapdb)?;
                }
                let created_at = crate::models::now_ts();
                ::sqlx::query(
                    "INSERT INTO wallet_memberships (wallet_id, platform_uid, is_default, created_at) VALUES (?, ?, ?, ?)",
                )
                .bind(wid)
                .bind(platform_uid)
                .bind(make_default as i64)
                .bind(created_at)
                .execute(&mut *tx)
                .await
                .map_err($mapdb)?;
                tx.commit().await.map_err($mapdb)?;
                Ok(crate::storage::WalletMembership {
                    wallet_id: wid.to_string(),
                    platform_uid: platform_uid.to_string(),
                    is_default: make_default,
                    created_at,
                })
            }

            async fn list_wallets(
                &self,
                platform_uid: &str,
            ) -> Result<Vec<crate::storage::WalletSummary>, crate::storage::StorageError> {
                let rows = ::sqlx::query(
                    "SELECT wallet_id, is_default, created_at FROM wallet_memberships WHERE platform_uid = ? ORDER BY is_default DESC, wallet_id ASC",
                )
                .bind(platform_uid)
                .fetch_all(&self.pool)
                .await
                .map_err($mapdb)?;
                Ok(rows
                    .into_iter()
                    .map(|r: <$q as ::sqlx::Database>::Row| Self::row_to_wallet_summary(&r))
                    .collect())
            }

            async fn get_default_wallet(
                &self,
                platform_uid: &str,
            ) -> Result<Option<String>, crate::storage::StorageError> {
                let v: Option<String> = ::sqlx::query_scalar(
                    "SELECT wallet_id FROM wallet_memberships WHERE platform_uid = ? ORDER BY is_default DESC, created_at ASC LIMIT 1",
                )
                .bind(platform_uid)
                .fetch_optional(&self.pool)
                .await
                .map_err($mapdb)?;
                Ok(v)
            }

            async fn set_default_wallet(
                &self,
                platform_uid: &str,
                wallet_id: &str,
            ) -> Result<(), crate::storage::StorageError> {
                let mut conn = self.pool.acquire().await.map_err($mapdb)?;
                let mut tx = conn.begin().await.map_err($mapdb)?;
                let cnt: i64 = ::sqlx::query_scalar(
                    "SELECT COUNT(*) FROM wallet_memberships WHERE wallet_id = ? AND platform_uid = ?",
                )
                .bind(wallet_id)
                .bind(platform_uid)
                .fetch_one(&mut *tx)
                .await
                .map_err($mapdb)?;
                if cnt == 0 {
                    return Err(crate::storage::StorageError::NotWalletHolder {
                        puid: platform_uid.into(),
                        wallet_id: wallet_id.into(),
                    });
                }
                ::sqlx::query("UPDATE wallet_memberships SET is_default = 0 WHERE platform_uid = ?")
                    .bind(platform_uid)
                    .execute(&mut *tx)
                    .await
                    .map_err($mapdb)?;
                ::sqlx::query(
                    "UPDATE wallet_memberships SET is_default = 1 WHERE wallet_id = ? AND platform_uid = ?",
                )
                .bind(wallet_id)
                .bind(platform_uid)
                .execute(&mut *tx)
                .await
                .map_err($mapdb)?;
                tx.commit().await.map_err($mapdb)?;
                Ok(())
            }

            async fn resolve_wallet(
                &self,
                platform_uid: &str,
                wallet_id: Option<&str>,
            ) -> Result<String, crate::storage::StorageError> {
                if let Some(w) = wallet_id.map(|v| v.trim()).filter(|v| !v.is_empty()) {
                    if !self.holds_wallet(platform_uid, w).await? {
                        return Err(crate::storage::StorageError::NotWalletHolder {
                            puid: platform_uid.into(),
                            wallet_id: w.into(),
                        });
                    }
                    return Ok(w.to_string());
                }
                self.get_default_wallet(platform_uid).await?.ok_or_else(|| {
                    crate::storage::StorageError::WalletNotFound(format!(
                        "no default wallet for {platform_uid}"
                    ))
                })
            }

            async fn holds_wallet(
                &self,
                platform_uid: &str,
                wallet_id: &str,
            ) -> Result<bool, crate::storage::StorageError> {
                let cnt: i64 = ::sqlx::query_scalar(
                    "SELECT COUNT(*) FROM wallet_memberships WHERE wallet_id = ? AND platform_uid = ?",
                )
                .bind(wallet_id)
                .bind(platform_uid)
                .fetch_one(&self.pool)
                .await
                .map_err($mapdb)?;
                Ok(cnt > 0)
            }

            async fn remove_wallet(
                &self,
                platform_uid: &str,
                wallet_id: &str,
            ) -> Result<crate::storage::RemoveWalletOutcome, crate::storage::StorageError> {
                let cnt: i64 = ::sqlx::query_scalar(
                    "SELECT COUNT(*) FROM wallet_memberships WHERE wallet_id = ?",
                )
                .bind(wallet_id)
                .fetch_one(&self.pool)
                .await
                .map_err($mapdb)?;
                if cnt <= 1 {
                    return Err(crate::storage::StorageError::LastWalletHolder(
                        wallet_id.to_string(),
                    ));
                }
                let d = ::sqlx::query(
                    "DELETE FROM wallet_memberships WHERE wallet_id = ? AND platform_uid = ?",
                )
                .bind(wallet_id)
                .bind(platform_uid)
                .execute(&self.pool)
                .await
                .map_err($mapdb)?
                .rows_affected();
                if d == 0 {
                    return Err(crate::storage::StorageError::NotWalletHolder {
                        puid: platform_uid.into(),
                        wallet_id: wallet_id.into(),
                    });
                }
                // 若删掉的是该钱包的默认持有者，把剩余里最早的一个补成默认
                let def: i64 = ::sqlx::query_scalar(
                    "SELECT COUNT(*) FROM wallet_memberships WHERE wallet_id = ? AND is_default = 1",
                )
                .bind(wallet_id)
                .fetch_one(&self.pool)
                .await
                .map_err($mapdb)?;
                if def == 0 {
                    let uid: Option<String> = ::sqlx::query_scalar(
                        "SELECT platform_uid FROM wallet_memberships WHERE wallet_id = ? ORDER BY created_at ASC LIMIT 1",
                    )
                    .bind(wallet_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err($mapdb)?;
                    if let Some(u) = uid {
                        ::sqlx::query(
                            "UPDATE wallet_memberships SET is_default = 1 WHERE wallet_id = ? AND platform_uid = ?",
                        )
                        .bind(wallet_id)
                        .bind(&u)
                        .execute(&self.pool)
                        .await
                        .map_err($mapdb)?;
                    }
                }
                Ok(crate::storage::RemoveWalletOutcome {
                    has_other_holders: cnt > 1,
                })
            }

            async fn wallet_holders(
                &self,
                wallet_id: &str,
            ) -> Result<Vec<String>, crate::storage::StorageError> {
                let rows: Vec<String> = ::sqlx::query_scalar(
                    "SELECT platform_uid FROM wallet_memberships WHERE wallet_id = ?",
                )
                .bind(wallet_id)
                .fetch_all(&self.pool)
                .await
                .map_err($mapdb)?;
                Ok(rows)
            }

            async fn save_join_request(
                &self,
                req: crate::storage::WalletJoinRequest,
            ) -> Result<(), crate::storage::StorageError> {
                let data = req.data.map(|v| v.to_string());
                // SQLite 用 INSERT OR REPLACE；MySQL 用等价的 ON DUPLICATE KEY UPDATE。
                #[cfg(feature = "mysql")]
                let sql = "INSERT INTO wallet_join_requests (code, platform_uid, created_at, expires_at, claimed, responder_puid, responder_platform_id, wallet_id, username, nickname, data) VALUES (?,?,?,?,?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE platform_uid = VALUES(platform_uid), created_at = VALUES(created_at), expires_at = VALUES(expires_at), claimed = VALUES(claimed), responder_puid = VALUES(responder_puid), responder_platform_id = VALUES(responder_platform_id), wallet_id = VALUES(wallet_id), username = VALUES(username), nickname = VALUES(nickname), data = VALUES(data)";
                #[cfg(not(feature = "mysql"))]
                let sql = "INSERT OR REPLACE INTO wallet_join_requests (code, platform_uid, created_at, expires_at, claimed, responder_puid, responder_platform_id, wallet_id, username, nickname, data) VALUES (?,?,?,?,?,?,?,?,?,?,?)";
                ::sqlx::query(sql)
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
                    .map_err($mapdb)?;
                Ok(())
            }

            async fn get_join_request(
                &self,
                code: &str,
            ) -> Result<Option<crate::storage::WalletJoinRequest>, crate::storage::StorageError> {
                let row = ::sqlx::query(
                    "SELECT code, platform_uid, created_at, expires_at, claimed, responder_puid, responder_platform_id, wallet_id, username, nickname, data FROM wallet_join_requests WHERE code = ?",
                )
                .bind(code)
                .fetch_optional(&self.pool)
                .await
                .map_err($mapdb)?;
                Ok(match row {
                    Some(r) => Some(Self::row_to_join_request(&r)?),
                    None => None,
                })
            }

            async fn claim_join_request(
                &self,
                code: &str,
                rpuid: &str,
                rpid: &str,
                wid: &str,
                username: Option<String>,
                nickname: Option<String>,
                data: Option<serde_json::Value>,
            ) -> Result<crate::storage::WalletJoinRequest, crate::storage::StorageError> {
                let mut conn = self.pool.acquire().await.map_err($mapdb)?;
                let mut tx = conn.begin().await.map_err($mapdb)?;
                let row = ::sqlx::query(
                    "SELECT code, platform_uid, created_at, expires_at, claimed, responder_puid, responder_platform_id, wallet_id, username, nickname, data FROM wallet_join_requests WHERE code = ?",
                )
                .bind(code)
                .fetch_optional(&mut *tx)
                .await
                .map_err($mapdb)?
                .ok_or_else(|| {
                    crate::storage::StorageError::InvalidOperation(format!(
                        "join code not found: {code}"
                    ))
                })?;
                let req = Self::row_to_join_request(&row)?;
                if req.claimed {
                    return Err(crate::storage::StorageError::InvalidOperation(
                        "join request already claimed".into(),
                    ));
                }
                if req.expires_at < crate::models::now_ts() {
                    return Err(crate::storage::StorageError::InvalidOperation(
                        "join code expired".into(),
                    ));
                }
                let d = data.as_ref().map(|v| v.to_string());
                ::sqlx::query(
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
                .map_err($mapdb)?;
                tx.commit().await.map_err($mapdb)?;
                Ok(crate::storage::WalletJoinRequest {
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
            ) -> Result<u64, crate::storage::StorageError> {
                let d = ::sqlx::query("DELETE FROM wallet_join_requests WHERE expires_at < ?")
                    .bind(now_ts)
                    .execute(&self.pool)
                    .await
                    .map_err($mapdb)?
                    .rows_affected();
                Ok(d)
            }
        }
    };
}

// MySQL 的钱包固有方法由宏展开生成: MySqlStorage 的 Storage trait 方法
// 转发到 Self::xxx 固有方法, 那些固有方法就来自下面的宏展开。
// SQLite 不在此展开 —— sqlite.rs 已手写完整的 trait 方法(内部直接写 SQL),
// 再展开会造成方法重复定义。
#[cfg(feature = "mysql")]
__impl_wallet_sql_mysql!();
