//! 長いデータ（文字列・バイナリ）をホスト層に保持し、イベントへ番号のみ載せる表（G-4）。

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// ホスト層データ表の識別番号。`0` は「データなし」の予約値として扱う。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct HostDataHandle(pub u64);

impl HostDataHandle {
    /// データなしを表す無効ハンドル。
    pub const NONE: Self = Self(0);

    /// 有効なデータハンドル（`!= 0`）かどうか。
    #[inline]
    pub const fn is_some(self) -> bool {
        self.0 != 0
    }
}

/// ホスト層データ表に格納される値。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostDataEntry {
    /// UTF-8 文字列。
    Text(String),
    /// 任意バイナリ列。
    Bytes(Vec<u8>),
}

impl HostDataEntry {
    /// 文字列として参照する（`Bytes` の場合は `None`）。
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Text(s) => Some(s.as_str()),
            Self::Bytes(_) => None,
        }
    }

    /// バイト列として参照する。
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Text(s) => s.as_bytes(),
            Self::Bytes(b) => b.as_slice(),
        }
    }
}

#[derive(Debug)]
struct UiHostTableInner {
    next_id: u64,
    entries: HashMap<u64, HostDataEntry>,
}

impl Default for UiHostTableInner {
    fn default() -> Self {
        Self {
            next_id: 1,
            entries: HashMap::new(),
        }
    }
}

/// スレッド間で共有可能なホスト層データ表。
///
/// 固定長ペイロード（`core` 側）には [`HostDataHandle`]（`u64`）のみを載せ、
/// 実体データはこの表で管理する。
#[derive(Clone, Debug, Default)]
pub struct UiHostTable {
    inner: Arc<RwLock<UiHostTableInner>>,
}

impl UiHostTable {
    /// 空のホスト層データ表を作成する。
    pub fn new() -> Self {
        Self::default()
    }

    /// 文字列を登録し、払い出された [`HostDataHandle`] を返す。
    pub fn insert_text(&self, text: impl Into<String>) -> HostDataHandle {
        self.insert_entry(HostDataEntry::Text(text.into()))
    }

    /// バイナリ列を登録し、払い出された [`HostDataHandle`] を返す。
    pub fn insert_bytes(&self, bytes: impl Into<Vec<u8>>) -> HostDataHandle {
        self.insert_entry(HostDataEntry::Bytes(bytes.into()))
    }

    fn insert_entry(&self, entry: HostDataEntry) -> HostDataHandle {
        let mut guard = match self.inner.write() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        let id = guard.next_id;
        guard.next_id = guard.next_id.saturating_add(1).max(1);
        guard.entries.insert(id, entry);
        HostDataHandle(id)
    }

    /// ハンドルに対応するエントリを取得する。
    pub fn get(&self, handle: HostDataHandle) -> Option<HostDataEntry> {
        if !handle.is_some() {
            return None;
        }
        let guard = match self.inner.read() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.entries.get(&handle.0).cloned()
    }

    /// ハンドルに対応する文字列を取得する（存在しない・またはバイナリの場合は `None`）。
    pub fn get_text(&self, handle: HostDataHandle) -> Option<String> {
        match self.get(handle)? {
            HostDataEntry::Text(s) => Some(s),
            HostDataEntry::Bytes(_) => None,
        }
    }

    /// 登録件数を返す。
    pub fn len(&self) -> usize {
        let guard = match self.inner.read() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.entries.len()
    }

    /// 表が空かどうかを返す。
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stores_and_retrieves_entries_by_handle() {
        let table = UiHostTable::new();
        assert!(table.is_empty());
        assert_eq!(table.get(HostDataHandle::NONE), None);

        let h1 = table.insert_text("注文確認ダイアログを開きました");
        let h2 = table.insert_bytes(vec![1, 2, 3, 4]);

        assert!(h1.is_some());
        assert_ne!(h1, h2);
        assert_eq!(table.len(), 2);
        assert_eq!(
            table.get_text(h1).as_deref(),
            Some("注文確認ダイアログを開きました")
        );
        assert_eq!(table.get_text(h2), None);
        assert_eq!(table.get(h2), Some(HostDataEntry::Bytes(vec![1, 2, 3, 4])));
    }
}
