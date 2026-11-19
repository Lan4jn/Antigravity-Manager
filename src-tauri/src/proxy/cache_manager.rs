//! Context Cache Manager — Tools Cache & Prefix Hash
//!
//! 维护 Tools 结构处理结果缓存以及组合前缀哈希计算。
//! 用于跨 session 复用相同 tool schema 的处理结果，减少冗余序列化与转换。
//!
//! 功能:
//!   - Tools Cache: raw_tools_json → processed_tools (跨 session 复用)
//!   - compute_prefix_hash: 计算 (systemInstruction + tools) 组合哈希供跟踪与链路日志使用

use dashmap::DashMap;
use sha2::{Digest, Sha256};
use std::time::{Duration, Instant};

// ===== Cache Limits =====
const TOOLS_CACHE_LIMIT: usize = 100;

// ===== TTL Constants =====
/// Tools Cache TTL: 30 min — 比最终内容缓存更长，因为不随 session 变化
const TOOLS_CACHE_TTL: Duration = Duration::from_secs(30 * 60);

// ===== Tools Cache =====

/// Tools Cache 条目: raw tools JSON → processed tools
#[derive(Debug, Clone)]
struct ToolsCacheEntry {
    /// 处理后的 tools JSON (序列化为字符串，使用时反序列化)
    tools_json: String,
    /// 创建/更新时间
    timestamp: Instant,
    /// 最近访问时间（用于 LRU 淘汰）
    last_accessed: Instant,
    /// 命中次数
    hit_count: u64,
}

// ===== Stats =====

/// 统计信息
#[derive(Debug, Clone, Default)]
pub struct LayerStats {
    /// Tools 缓存统计
    pub tools_total: u64,
    pub tools_hits: u64,
    pub tools_misses: u64,
    /// 当前活跃条目数
    pub active_tools_entries: usize,
}

// ===== CacheManager =====

/// Context Cache Manager
pub struct CacheManager {
    /// raw tools hash → processed tools JSON
    tools_cache: DashMap<String, ToolsCacheEntry>,
    /// Tools 统计
    tools_stats: std::sync::RwLock<(u64, u64, u64)>,
}

impl Default for CacheManager {
    fn default() -> Self {
        Self::new()
    }
}

/// 当 DashMap 大小超过 limit 且清除过期条目后仍超过 limit 时，
/// 淘汰时间戳最旧的条目直至 map.len() <= limit。
///
/// 注意 DashMap 的操作安全：
/// 迭代器和 Entry 读锁必须在作用域内完全释放，之后再调用 remove，
/// 严禁持有 DashMap shard 读锁的同时调用 remove，否则会导致死锁。
fn evict_oldest_dashmap<V, T: Ord, F>(map: &DashMap<String, V>, limit: usize, mut get_time: F)
where
    F: FnMut(&V) -> T,
{
    while map.len() > limit {
        let oldest_key = {
            let iter = map.iter();
            iter.min_by_key(|entry| get_time(entry.value()))
                .map(|entry| entry.key().clone())
        };

        if let Some(key) = oldest_key {
            map.remove(&key);
        } else {
            break;
        }
    }
}

impl CacheManager {
    /// 创建新的 CacheManager
    pub fn new() -> Self {
        Self {
            tools_cache: DashMap::new(),
            tools_stats: std::sync::RwLock::new((0, 0, 0)),
        }
    }

    // ===== Shared Utilities =====

    /// SHA256 快速哈希
    fn sha256_hex(data: &[u8]) -> String {
        let mut hasher = Sha256::new();
        hasher.update(data);
        format!("{:x}", hasher.finalize())
    }

    /// 检查 Instant 是否已过期
    fn is_expired(timestamp: Instant, ttl: Duration) -> bool {
        timestamp.elapsed() > ttl
    }

    // ===== Tools Cache =====

    /// 查找已缓存的 processed tools
    ///
    /// 返回 Some(tools_json_string) 如果缓存有效，否则 None
    pub fn lookup_tools(&self, raw_hash: &str) -> Option<String> {
        if let Ok(mut stats) = self.tools_stats.write() {
            stats.0 += 1;
        }

        let mut hit = false;
        let mut expired = false;
        let mut json = None;

        if let Some(entry) = self.tools_cache.get(raw_hash) {
            if !Self::is_expired(entry.timestamp, TOOLS_CACHE_TTL) {
                hit = true;
                json = Some(entry.tools_json.clone());
            } else {
                expired = true;
            }
        }

        if hit {
            if let Ok(mut stats) = self.tools_stats.write() {
                stats.1 += 1;
            }
            if let Some(mut e) = self.tools_cache.get_mut(raw_hash) {
                e.hit_count += 1;
                e.last_accessed = Instant::now();
            }
            tracing::debug!(
                "[CacheManager:Tools] HIT hash={}",
                &raw_hash[..raw_hash.len().min(16)]
            );
            return json;
        }

        if expired {
            self.tools_cache.remove_if(raw_hash, |_, entry| {
                Self::is_expired(entry.timestamp, TOOLS_CACHE_TTL)
            });
            if let Ok(mut stats) = self.tools_stats.write() {
                stats.2 += 1;
            }
            tracing::debug!(
                "[CacheManager:Tools] EXPIRED hash={}",
                &raw_hash[..raw_hash.len().min(16)]
            );
            return None;
        }

        if let Ok(mut stats) = self.tools_stats.write() {
            stats.2 += 1;
        }
        tracing::debug!(
            "[CacheManager:Tools] MISS hash={}",
            &raw_hash[..raw_hash.len().min(16)]
        );
        None
    }

    /// 存入 Tools: raw → processed tools JSON
    pub fn cache_tools(&self, raw_hash: String, tools_json: String) {
        let now = Instant::now();
        let entry = ToolsCacheEntry {
            tools_json,
            timestamp: now,
            last_accessed: now,
            hit_count: 0,
        };

        self.tools_cache.insert(raw_hash.clone(), entry);
        tracing::debug!(
            "[CacheManager:Tools] INSERT hash={}",
            &raw_hash[..raw_hash.len().min(16)]
        );

        if self.tools_cache.len() > TOOLS_CACHE_LIMIT {
            let before = self.tools_cache.len();
            self.tools_cache
                .retain(|_, v| !Self::is_expired(v.timestamp, TOOLS_CACHE_TTL));
            evict_oldest_dashmap(&self.tools_cache, TOOLS_CACHE_LIMIT, |v| v.last_accessed);
            let after = self.tools_cache.len();
            if before != after {
                tracing::debug!(
                    "[CacheManager:Tools] LRU cleanup: {} → {} (limit: {})",
                    before,
                    after,
                    TOOLS_CACHE_LIMIT
                );
            }
        }
    }

    /// 计算 Tools key: SHA256(raw tools JSON string)
    pub fn compute_tools_key(raw_tools_json: &str) -> String {
        Self::sha256_hex(raw_tools_json.as_bytes())
    }

    /// 计算稳定的组合前缀哈希
    ///
    /// 输入: systemInstruction 和 tools 的 JSON 字符串
    pub fn compute_prefix_hash(si_json: &str, tools_json: &str) -> String {
        let si_hash = Self::sha256_hex(si_json.as_bytes());
        let tools_hash = if tools_json.is_empty() {
            String::from("no-tools")
        } else {
            Self::sha256_hex(tools_json.as_bytes())
        };
        // 组合: SHA256(si_hash + "::" + tools_hash)
        Self::sha256_hex(format!("{}::{}", si_hash, tools_hash).as_bytes())
    }

    // ===== Stats & Management =====

    /// 获取统计信息
    pub fn get_layer_stats(&self) -> LayerStats {
        let tools = self.tools_stats.read().unwrap();

        LayerStats {
            tools_total: tools.0,
            tools_hits: tools.1,
            tools_misses: tools.2,
            active_tools_entries: self.tools_cache.len(),
        }
    }

    /// 淘汰所有过期条目
    pub fn evict_expired(&self) -> usize {
        let tools_before = self.tools_cache.len();
        self.tools_cache
            .retain(|_, v| !Self::is_expired(v.timestamp, TOOLS_CACHE_TTL));

        let total = tools_before - self.tools_cache.len();
        if total > 0 {
            tracing::debug!("[CacheManager] Evicted {} expired tools entries", total);
        }
        total
    }

    /// 清空缓存和统计
    pub fn clear(&self) {
        self.tools_cache.clear();
        if let Ok(mut s) = self.tools_stats.write() {
            *s = (0, 0, 0);
        }
        tracing::info!("[CacheManager] Tools cache cleared");
    }

}

// ===== Global Singleton =====

use std::sync::LazyLock;
static GLOBAL_CACHE_MANAGER: LazyLock<CacheManager> = LazyLock::new(CacheManager::new);

/// 获取全局 CacheManager 单例
pub fn global_cache_manager() -> &'static CacheManager {
    &GLOBAL_CACHE_MANAGER
}

// ===== Tests =====

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tools_cache_insert_and_lookup() {
        let cm = CacheManager::new();
        let raw = r#"[{"functionDeclarations":[{"name":"tool_a"}]}]"#;
        let key = CacheManager::compute_tools_key(raw);

        assert!(cm.lookup_tools(&key).is_none());

        cm.cache_tools(key.clone(), raw.to_string());
        assert_eq!(cm.lookup_tools(&key), Some(raw.to_string()));
    }

    #[test]
    fn test_tools_cache_hit_count() {
        let cm = CacheManager::new();
        let key = CacheManager::compute_tools_key("[{}]");
        cm.cache_tools(key.clone(), "[{}]".to_string());

        cm.lookup_tools(&key);
        cm.lookup_tools(&key);
        cm.lookup_tools(&key);

        let stats = cm.get_layer_stats();
        assert_eq!(stats.tools_total, 3);
        assert_eq!(stats.tools_hits, 3);
    }

    #[test]
    fn test_compute_prefix_hash_deterministic() {
        let si1 = r#"{"role":"user","parts":[{"text":"system prompt"}]}"#;
        let tools1 = r#"[{"functionDeclarations":[{"name":"test_tool"}]}]"#;

        let hash1 = CacheManager::compute_prefix_hash(si1, tools1);
        let hash2 = CacheManager::compute_prefix_hash(si1, tools1);
        assert_eq!(hash1, hash2, "Same inputs must produce same hash");
    }

    #[test]
    fn test_compute_prefix_hash_different_si() {
        let si_a = r#"{"role":"user","parts":[{"text":"system A"}]}"#;
        let si_b = r#"{"role":"user","parts":[{"text":"system B"}]}"#;
        let tools = r#"[{"functionDeclarations":[]}]"#;

        let hash_a = CacheManager::compute_prefix_hash(si_a, tools);
        let hash_b = CacheManager::compute_prefix_hash(si_b, tools);
        assert_ne!(hash_a, hash_b, "Different SI must produce different hash");
    }

    #[test]
    fn test_compute_prefix_hash_different_tools() {
        let si = r#"{"role":"user","parts":[{"text":"system"}]}"#;
        let tools_a = r#"[{"functionDeclarations":[{"name":"a"}]}]"#;
        let tools_b = r#"[{"functionDeclarations":[{"name":"b"}]}]"#;

        let hash_a = CacheManager::compute_prefix_hash(si, tools_a);
        let hash_b = CacheManager::compute_prefix_hash(si, tools_b);
        assert_ne!(
            hash_a, hash_b,
            "Different tools must produce different hash"
        );
    }

    #[test]
    fn test_compute_prefix_hash_empty_tools() {
        let si = "some si";
        let tools_empty = "";

        let hash = CacheManager::compute_prefix_hash(si, tools_empty);
        assert!(!hash.is_empty());
    }

    #[test]
    fn test_clear() {
        let cm = CacheManager::new();

        cm.cache_tools("tools".to_string(), "{}".to_string());
        assert_eq!(cm.get_layer_stats().active_tools_entries, 1);

        cm.clear();

        let stats = cm.get_layer_stats();
        assert_eq!(stats.active_tools_entries, 0);
        assert_eq!(stats.tools_total, 0);
    }

    #[test]
    fn test_global_singleton() {
        let cm = global_cache_manager();
        cm.clear();
        let stats = cm.get_layer_stats();
        assert_eq!(stats.tools_total, 0);
        assert_eq!(stats.active_tools_entries, 0);
    }

    #[test]
    fn test_tools_cache_capacity_limit_lru() {
        let cm = CacheManager::new();

        cm.cache_tools("tools_oldest".to_string(), "{}".to_string());
        std::thread::sleep(std::time::Duration::from_millis(5));

        for i in 0..TOOLS_CACHE_LIMIT {
            cm.cache_tools(format!("tools_{}", i), format!("{{\"id\": {}}}", i));
        }

        let stats = cm.get_layer_stats();
        assert_eq!(stats.active_tools_entries, TOOLS_CACHE_LIMIT);
        assert_eq!(cm.lookup_tools("tools_oldest"), None);

        let newest_key = format!("tools_{}", TOOLS_CACHE_LIMIT - 1);
        assert!(cm.lookup_tools(&newest_key).is_some());
    }

    #[test]
    fn test_dashmap_concurrent_writes_capacity_convergence() {
        use std::sync::{Arc, Barrier};
        use std::thread;

        let cm = Arc::new(CacheManager::new());
        let num_threads = 8;
        let writes_per_thread = 100; // 并发写入 800 项，超过工具缓存上限
        let barrier = Arc::new(Barrier::new(num_threads));

        let mut handles = Vec::new();
        for thread_idx in 0..num_threads {
            let cm_clone = cm.clone();
            let barrier_clone = barrier.clone();
            handles.push(thread::spawn(move || {
                // 等待所有工作线程就绪后同时发起并发写入
                barrier_clone.wait();
                for i in 0..writes_per_thread {
                    let key = format!("th_{}_k_{}", thread_idx, i);
                    cm_clone.cache_tools(key, format!("{{\"tool\": {}}}", i));
                }
            }));
        }

        // 真实超时机制：利用 mpsc 通道在 10 秒超时内等待全部线程 join，超时即暴露死锁
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let monitor_handle = std::thread::spawn(move || {
            for h in handles {
                h.join().expect("Worker thread panicked");
            }
            let _ = done_tx.send(());
        });

        done_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("Deadlock detected in concurrent DashMap writes: threads did not finish within 10s timeout!");
        monitor_handle.join().expect("Monitor thread panicked");

        let stats = cm.get_layer_stats();
        assert!(
            stats.active_tools_entries <= TOOLS_CACHE_LIMIT,
            "Tools cache must converge: {} <= {}",
            stats.active_tools_entries,
            TOOLS_CACHE_LIMIT
        );
    }

    #[test]
    fn test_tools_cache_true_lru_access_promotes_entry() {
        let cm = CacheManager::new();

        cm.cache_tools("tools_a".to_string(), "{}".to_string());
        std::thread::sleep(std::time::Duration::from_millis(10));
        cm.cache_tools("tools_b".to_string(), "{}".to_string());
        std::thread::sleep(std::time::Duration::from_millis(10));

        // 访问 tools_a，使其活跃时间戳更新为最新
        assert!(cm.lookup_tools("tools_a").is_some());
        std::thread::sleep(std::time::Duration::from_millis(10));

        // 填充至超出 TOOLS_CACHE_LIMIT (超限 1 项)
        for i in 0..(TOOLS_CACHE_LIMIT - 1) {
            cm.cache_tools(format!("tools_fill_{}", i), "{}".to_string());
        }

        let stats = cm.get_layer_stats();
        assert_eq!(stats.active_tools_entries, TOOLS_CACHE_LIMIT);
        // tools_a 被访问过，因此未被访问的 tools_b 比 tools_a 先被淘汰
        assert_eq!(cm.lookup_tools("tools_b"), None);
        assert!(cm.lookup_tools("tools_a").is_some());
    }
}
