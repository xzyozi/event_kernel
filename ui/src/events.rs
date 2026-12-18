//! 画面（UI）側で定義するイベント種別と固定長ペイロード（G-3、`#82` Q-2）。
//!
//! `EK-DS-001` 2.4節のとおり、観測イベントは `6..=15`、応答イベントは `19..=31` の範囲で
//! 画面側クレートが独自に定義する（`core` は中身を解釈しない）。

use crate::host_table::HostDataHandle;

/// 本クレートの全標準 UI ペイロードの固定長（32 バイト）。
pub const UI_PAYLOAD_SIZE: usize = 32;

/// 画面側イベント種別定数。
pub mod ui_event_type {
    /// 画面からの操作イベント（観測 `6`）。
    pub const UI_ACTION: u16 = 6;
    /// パラメータ・設定更新イベント（観測 `7`）。
    pub const UI_PARAMETER_UPDATE: u16 = 7;
    /// 表示範囲・同期要求イベント（観測 `8`）。
    pub const UI_VIEWPORT_SYNC: u16 = 8;
    /// 長文テキスト・任意データ入力イベント（観測 `9`、実体は [`crate::UiHostTable`]）。
    pub const UI_TEXT_INPUT: u16 = 9;

    /// 画面へ返す状態差分・表示更新応答（応答 `19`）。
    pub const UI_STATE_DIFF: u16 = 19;
    /// 画面へ返す通知・メッセージ応答（応答 `20`）。
    pub const UI_NOTIFICATION: u16 = 20;

    /// UI 向け観測イベント（`6..=15`）かどうか。
    #[inline]
    pub const fn is_ui_observation(event_type: u16) -> bool {
        matches!(event_type, 6..=15)
    }

    /// UI 向け応答イベント（`19..=31`）かどうか。
    #[inline]
    pub const fn is_ui_response(event_type: u16) -> bool {
        matches!(event_type, 19..=31)
    }
}

#[inline]
fn write_u32_le(dst: &mut [u8], offset: usize, val: u32) {
    if let Some(slice) = dst.get_mut(offset..offset + 4) {
        slice.copy_from_slice(&val.to_le_bytes());
    }
}

#[inline]
fn write_i32_le(dst: &mut [u8], offset: usize, val: i32) {
    if let Some(slice) = dst.get_mut(offset..offset + 4) {
        slice.copy_from_slice(&val.to_le_bytes());
    }
}

#[inline]
fn write_u64_le(dst: &mut [u8], offset: usize, val: u64) {
    if let Some(slice) = dst.get_mut(offset..offset + 8) {
        slice.copy_from_slice(&val.to_le_bytes());
    }
}

#[inline]
fn write_i64_le(dst: &mut [u8], offset: usize, val: i64) {
    if let Some(slice) = dst.get_mut(offset..offset + 8) {
        slice.copy_from_slice(&val.to_le_bytes());
    }
}

#[inline]
fn read_u32_le(src: &[u8], offset: usize) -> Option<u32> {
    let bytes: [u8; 4] = src.get(offset..offset + 4)?.try_into().ok()?;
    Some(u32::from_le_bytes(bytes))
}

#[inline]
fn read_i32_le(src: &[u8], offset: usize) -> Option<i32> {
    let bytes: [u8; 4] = src.get(offset..offset + 4)?.try_into().ok()?;
    Some(i32::from_le_bytes(bytes))
}

#[inline]
fn read_u64_le(src: &[u8], offset: usize) -> Option<u64> {
    let bytes: [u8; 8] = src.get(offset..offset + 8)?.try_into().ok()?;
    Some(u64::from_le_bytes(bytes))
}

#[inline]
fn read_i64_le(src: &[u8], offset: usize) -> Option<i64> {
    let bytes: [u8; 8] = src.get(offset..offset + 8)?.try_into().ok()?;
    Some(i64::from_le_bytes(bytes))
}

/// 画面操作イベント（`UI_ACTION = 6`、32 バイト）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UiActionPayload {
    pub widget_id: u64,
    pub action_code: u32,
    pub flags: u32,
    pub value_i64: i64,
    pub data_handle: HostDataHandle,
}

impl UiActionPayload {
    pub fn encode_into(&self, dst: &mut [u8]) -> Option<usize> {
        if dst.len() < UI_PAYLOAD_SIZE {
            return None;
        }
        write_u64_le(dst, 0, self.widget_id);
        write_u32_le(dst, 8, self.action_code);
        write_u32_le(dst, 12, self.flags);
        write_i64_le(dst, 16, self.value_i64);
        write_u64_le(dst, 24, self.data_handle.0);
        Some(UI_PAYLOAD_SIZE)
    }

    pub fn decode_from(src: &[u8]) -> Option<Self> {
        if src.len() < UI_PAYLOAD_SIZE {
            return None;
        }
        Some(Self {
            widget_id: read_u64_le(src, 0)?,
            action_code: read_u32_le(src, 8)?,
            flags: read_u32_le(src, 12)?,
            value_i64: read_i64_le(src, 16)?,
            data_handle: HostDataHandle(read_u64_le(src, 24)?),
        })
    }
}

/// パラメータ更新イベント（`UI_PARAMETER_UPDATE = 7`、32 バイト）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UiParameterUpdatePayload {
    pub param_id: u64,
    pub value_i64: i64,
    pub scale_exp: i32,
    pub flags: u32,
    pub data_handle: HostDataHandle,
}

impl UiParameterUpdatePayload {
    pub fn encode_into(&self, dst: &mut [u8]) -> Option<usize> {
        if dst.len() < UI_PAYLOAD_SIZE {
            return None;
        }
        write_u64_le(dst, 0, self.param_id);
        write_i64_le(dst, 8, self.value_i64);
        write_i32_le(dst, 16, self.scale_exp);
        write_u32_le(dst, 20, self.flags);
        write_u64_le(dst, 24, self.data_handle.0);
        Some(UI_PAYLOAD_SIZE)
    }

    pub fn decode_from(src: &[u8]) -> Option<Self> {
        if src.len() < UI_PAYLOAD_SIZE {
            return None;
        }
        Some(Self {
            param_id: read_u64_le(src, 0)?,
            value_i64: read_i64_le(src, 8)?,
            scale_exp: read_i32_le(src, 16)?,
            flags: read_u32_le(src, 20)?,
            data_handle: HostDataHandle(read_u64_le(src, 24)?),
        })
    }
}

/// 表示範囲・同期要求イベント（`UI_VIEWPORT_SYNC = 8`、32 バイト）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UiViewportSyncPayload {
    pub view_id: u64,
    pub start_ns: i64,
    pub end_ns: i64,
    pub max_rows: u32,
    pub flags: u32,
}

impl UiViewportSyncPayload {
    pub fn encode_into(&self, dst: &mut [u8]) -> Option<usize> {
        if dst.len() < UI_PAYLOAD_SIZE {
            return None;
        }
        write_u64_le(dst, 0, self.view_id);
        write_i64_le(dst, 8, self.start_ns);
        write_i64_le(dst, 16, self.end_ns);
        write_u32_le(dst, 24, self.max_rows);
        write_u32_le(dst, 28, self.flags);
        Some(UI_PAYLOAD_SIZE)
    }

    pub fn decode_from(src: &[u8]) -> Option<Self> {
        if src.len() < UI_PAYLOAD_SIZE {
            return None;
        }
        Some(Self {
            view_id: read_u64_le(src, 0)?,
            start_ns: read_i64_le(src, 8)?,
            end_ns: read_i64_le(src, 16)?,
            max_rows: read_u32_le(src, 24)?,
            flags: read_u32_le(src, 28)?,
        })
    }
}

/// テキスト・任意データ入力イベント（`UI_TEXT_INPUT = 9`、32 バイト）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UiTextInputPayload {
    pub widget_id: u64,
    pub data_handle: HostDataHandle,
    pub kind: u32,
    pub flags: u32,
    pub reserved: u64,
}

impl UiTextInputPayload {
    pub fn encode_into(&self, dst: &mut [u8]) -> Option<usize> {
        if dst.len() < UI_PAYLOAD_SIZE {
            return None;
        }
        write_u64_le(dst, 0, self.widget_id);
        write_u64_le(dst, 8, self.data_handle.0);
        write_u32_le(dst, 16, self.kind);
        write_u32_le(dst, 20, self.flags);
        write_u64_le(dst, 24, self.reserved);
        Some(UI_PAYLOAD_SIZE)
    }

    pub fn decode_from(src: &[u8]) -> Option<Self> {
        if src.len() < UI_PAYLOAD_SIZE {
            return None;
        }
        Some(Self {
            widget_id: read_u64_le(src, 0)?,
            data_handle: HostDataHandle(read_u64_le(src, 8)?),
            kind: read_u32_le(src, 16)?,
            flags: read_u32_le(src, 20)?,
            reserved: read_u64_le(src, 24)?,
        })
    }
}

/// 画面状態差分応答（`UI_STATE_DIFF = 19`、32 バイト）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UiStateDiffPayload {
    pub target_id: u64,
    pub revision: u64,
    pub value_i64: i64,
    pub data_handle: HostDataHandle,
}

impl UiStateDiffPayload {
    pub fn encode_into(&self, dst: &mut [u8]) -> Option<usize> {
        if dst.len() < UI_PAYLOAD_SIZE {
            return None;
        }
        write_u64_le(dst, 0, self.target_id);
        write_u64_le(dst, 8, self.revision);
        write_i64_le(dst, 16, self.value_i64);
        write_u64_le(dst, 24, self.data_handle.0);
        Some(UI_PAYLOAD_SIZE)
    }

    pub fn decode_from(src: &[u8]) -> Option<Self> {
        if src.len() < UI_PAYLOAD_SIZE {
            return None;
        }
        Some(Self {
            target_id: read_u64_le(src, 0)?,
            revision: read_u64_le(src, 8)?,
            value_i64: read_i64_le(src, 16)?,
            data_handle: HostDataHandle(read_u64_le(src, 24)?),
        })
    }
}

/// 画面通知応答（`UI_NOTIFICATION = 20`、32 バイト）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UiNotificationPayload {
    pub level: u32,
    pub code: u32,
    pub target_id: u64,
    pub value_i64: i64,
    pub data_handle: HostDataHandle,
}

impl UiNotificationPayload {
    pub fn encode_into(&self, dst: &mut [u8]) -> Option<usize> {
        if dst.len() < UI_PAYLOAD_SIZE {
            return None;
        }
        write_u32_le(dst, 0, self.level);
        write_u32_le(dst, 4, self.code);
        write_u64_le(dst, 8, self.target_id);
        write_i64_le(dst, 16, self.value_i64);
        write_u64_le(dst, 24, self.data_handle.0);
        Some(UI_PAYLOAD_SIZE)
    }

    pub fn decode_from(src: &[u8]) -> Option<Self> {
        if src.len() < UI_PAYLOAD_SIZE {
            return None;
        }
        Some(Self {
            level: read_u32_le(src, 0)?,
            code: read_u32_le(src, 4)?,
            target_id: read_u64_le(src, 8)?,
            value_i64: read_i64_le(src, 16)?,
            data_handle: HostDataHandle(read_u64_le(src, 24)?),
        })
    }
}

/// 種別ごとに復号した UI ペイロード。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UiDecodedPayload {
    Action(UiActionPayload),
    ParameterUpdate(UiParameterUpdatePayload),
    ViewportSync(UiViewportSyncPayload),
    TextInput(UiTextInputPayload),
    StateDiff(UiStateDiffPayload),
    Notification(UiNotificationPayload),
}

impl UiDecodedPayload {
    /// `event_type` とバイト列から該当する UI ペイロードを復号する。
    pub fn decode(event_type: u16, src: &[u8]) -> Option<Self> {
        match event_type {
            ui_event_type::UI_ACTION => UiActionPayload::decode_from(src).map(Self::Action),
            ui_event_type::UI_PARAMETER_UPDATE => {
                UiParameterUpdatePayload::decode_from(src).map(Self::ParameterUpdate)
            }
            ui_event_type::UI_VIEWPORT_SYNC => {
                UiViewportSyncPayload::decode_from(src).map(Self::ViewportSync)
            }
            ui_event_type::UI_TEXT_INPUT => {
                UiTextInputPayload::decode_from(src).map(Self::TextInput)
            }
            ui_event_type::UI_STATE_DIFF => {
                UiStateDiffPayload::decode_from(src).map(Self::StateDiff)
            }
            ui_event_type::UI_NOTIFICATION => {
                UiNotificationPayload::decode_from(src).map(Self::Notification)
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_all_ui_payloads() {
        let mut buf = [0u8; UI_PAYLOAD_SIZE];

        let action = UiActionPayload {
            widget_id: 101,
            action_code: 2,
            flags: 1,
            value_i64: -42,
            data_handle: HostDataHandle(7),
        };
        assert_eq!(action.encode_into(&mut buf), Some(UI_PAYLOAD_SIZE));
        assert_eq!(
            UiDecodedPayload::decode(ui_event_type::UI_ACTION, &buf),
            Some(UiDecodedPayload::Action(action))
        );

        let diff = UiStateDiffPayload {
            target_id: 55,
            revision: 3,
            value_i64: 12345,
            data_handle: HostDataHandle(9),
        };
        assert_eq!(diff.encode_into(&mut buf), Some(UI_PAYLOAD_SIZE));
        assert_eq!(
            UiDecodedPayload::decode(ui_event_type::UI_STATE_DIFF, &buf),
            Some(UiDecodedPayload::StateDiff(diff))
        );
    }
}
