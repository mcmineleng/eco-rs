++ b/src/bind_storage.rs
//! 加入码生成辅助。
//!
//! 旧的 `bind.rs`（BindBus 内存态）保留未动；新流程的加入请求由 storage 层
//! （`WalletJoinRequest` / `join_requests` 表）持久化，这里只放码生成逻辑。

use rand::Rng;

/// 按给定字符集与长度生成加入码。长度裁剪到 [4, 64]。
pub fn generate_join_code(charset: &str, len: usize) -> String {
    let cs: Vec<char> = charset.chars().collect();
    if cs.is_empty() { return String::new(); }
    let n = len.clamp(4, 64);
    let mut rng = rand::thread_rng();
    (0..n).map(|_| cs[rng.gen_range(0..cs.len())]).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn code_len_and_charset() {
        let c = generate_join_code("ABCDEFGHJKLMNPQRSTUVWXYZ23456789", 8);
        assert_eq!(c.chars().count(), 8);
        assert!(c.chars().all(|ch| ch.is_ascii_alphanumeric()));
    }
}
