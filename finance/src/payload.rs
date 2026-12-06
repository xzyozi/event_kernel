//! `EK-DS-001` 2.4節の金融イベント標準ペイロードのゼロアロケーション符号化・復号。
//!
//! すべての型・ビューは `&[u8]` / `&mut [u8]` に対する `#[inline]` な値変換・参照で実装し、
//! ホットパスでのヒープ確保（`NFR-02`）を発生させない。

#[inline]
fn read_u16_le(src: &[u8], off: usize) -> Option<u16> {
    let bytes: [u8; 2] = src.get(off..off + 2)?.try_into().ok()?;
    Some(u16::from_le_bytes(bytes))
}

#[inline]
fn read_u32_le(src: &[u8], off: usize) -> Option<u32> {
    let bytes: [u8; 4] = src.get(off..off + 4)?.try_into().ok()?;
    Some(u32::from_le_bytes(bytes))
}

#[inline]
fn read_i32_le(src: &[u8], off: usize) -> Option<i32> {
    let bytes: [u8; 4] = src.get(off..off + 4)?.try_into().ok()?;
    Some(i32::from_le_bytes(bytes))
}

#[inline]
fn read_u64_le(src: &[u8], off: usize) -> Option<u64> {
    let bytes: [u8; 8] = src.get(off..off + 8)?.try_into().ok()?;
    Some(u64::from_le_bytes(bytes))
}

#[inline]
fn read_i64_le(src: &[u8], off: usize) -> Option<i64> {
    let bytes: [u8; 8] = src.get(off..off + 8)?.try_into().ok()?;
    Some(i64::from_le_bytes(bytes))
}

#[inline]
fn write_bytes_at(dst: &mut [u8], off: usize, src: &[u8]) {
    if let Some(slot) = dst.get_mut(off..off + src.len()) {
        slot.copy_from_slice(src);
    }
}

/// `Tick`（`event_type = 1`、最小長 24B）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tick {
    pub instrument_id: u32,
    pub side: i8,
    pub price: i64,
    pub qty: i64,
}

impl Tick {
    pub const MIN_BYTES: usize = 24;

    #[inline]
    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() < Self::MIN_BYTES {
            return None;
        }
        Some(Self {
            instrument_id: read_u32_le(src, 0)?,
            side: *src.get(4)? as i8,
            price: read_i64_le(src, 8)?,
            qty: read_i64_le(src, 16)?,
        })
    }

    #[inline]
    pub fn encode_into(&self, dst: &mut [u8]) -> bool {
        if dst.len() < Self::MIN_BYTES {
            return false;
        }
        dst.fill(0);
        write_bytes_at(dst, 0, &self.instrument_id.to_le_bytes());
        if let Some(slot) = dst.get_mut(4) {
            *slot = self.side as u8;
        }
        write_bytes_at(dst, 8, &self.price.to_le_bytes());
        write_bytes_at(dst, 16, &self.qty.to_le_bytes());
        true
    }
}

/// `Bar`（OHLCV、`event_type = 2`、最小長 48B）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Bar {
    pub instrument_id: u32,
    pub open: i64,
    pub high: i64,
    pub low: i64,
    pub close: i64,
    pub volume: i64,
}

impl Bar {
    pub const MIN_BYTES: usize = 48;

    #[inline]
    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() < Self::MIN_BYTES {
            return None;
        }
        Some(Self {
            instrument_id: read_u32_le(src, 0)?,
            open: read_i64_le(src, 8)?,
            high: read_i64_le(src, 16)?,
            low: read_i64_le(src, 24)?,
            close: read_i64_le(src, 32)?,
            volume: read_i64_le(src, 40)?,
        })
    }

    #[inline]
    pub fn encode_into(&self, dst: &mut [u8]) -> bool {
        if dst.len() < Self::MIN_BYTES {
            return false;
        }
        dst.fill(0);
        write_bytes_at(dst, 0, &self.instrument_id.to_le_bytes());
        write_bytes_at(dst, 8, &self.open.to_le_bytes());
        write_bytes_at(dst, 16, &self.high.to_le_bytes());
        write_bytes_at(dst, 24, &self.low.to_le_bytes());
        write_bytes_at(dst, 32, &self.close.to_le_bytes());
        write_bytes_at(dst, 40, &self.volume.to_le_bytes());
        true
    }
}

/// `BookUpdate` の 1 段分（`price` + `qty`、16B）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BookLevel {
    pub price: i64,
    pub qty: i64,
}

/// `BookUpdate`（`event_type = 3`、最小長 8B、既定 64B 時上限 3 段・最大 16 段）のゼロコピービュー。
#[derive(Clone, Copy, Debug)]
pub struct BookUpdateView<'a> {
    raw: &'a [u8],
}

impl<'a> BookUpdateView<'a> {
    pub const MIN_BYTES: usize = 8;
    pub const MAX_LEVELS: usize = 16;

    #[inline]
    pub fn parse(raw: &'a [u8]) -> Option<Self> {
        if raw.len() < Self::MIN_BYTES {
            return None;
        }
        let count = usize::from(*raw.get(4)?);
        let max_fit = (raw.len() - Self::MIN_BYTES) / 16;
        if count > Self::MAX_LEVELS || count > max_fit {
            return None;
        }
        Some(Self { raw })
    }

    #[inline]
    pub fn instrument_id(&self) -> u32 {
        read_u32_le(self.raw, 0).unwrap_or(0)
    }

    #[inline]
    pub fn level_count(&self) -> usize {
        self.raw.get(4).map_or(0, |&b| usize::from(b))
    }

    #[inline]
    pub fn is_snapshot(&self) -> bool {
        self.raw.get(5).is_some_and(|&f| (f & 0x01) != 0)
    }

    #[inline]
    pub fn side_mask(&self) -> u16 {
        read_u16_le(self.raw, 6).unwrap_or(0)
    }

    /// `idx` 番目の段を `(is_ask, BookLevel)` として返す。
    #[inline]
    pub fn level(&self, idx: usize) -> Option<(bool, BookLevel)> {
        if idx >= self.level_count() {
            return None;
        }
        let base = Self::MIN_BYTES + idx * 16;
        let is_ask = (self.side_mask() & (1u16 << idx)) != 0;
        let price = read_i64_le(self.raw, base)?;
        let qty = read_i64_le(self.raw, base + 8)?;
        Some((is_ask, BookLevel { price, qty }))
    }
}

/// `BookUpdate` を `dst` へゼロアロケーションで書き込む。`levels` の各要素は `(is_ask, BookLevel)`。
#[inline]
pub fn write_book_update(
    dst: &mut [u8],
    instrument_id: u32,
    is_snapshot: bool,
    levels: &[(bool, BookLevel)],
) -> bool {
    let needed = BookUpdateView::MIN_BYTES + levels.len() * 16;
    if levels.len() > BookUpdateView::MAX_LEVELS || dst.len() < needed {
        return false;
    }
    dst.fill(0);
    write_bytes_at(dst, 0, &instrument_id.to_le_bytes());
    if let Some(slot) = dst.get_mut(4) {
        *slot = levels.len() as u8;
    }
    if let Some(slot) = dst.get_mut(5) {
        *slot = u8::from(is_snapshot);
    }
    let mut mask = 0u16;
    for (idx, &(is_ask, level)) in levels.iter().enumerate() {
        if is_ask {
            mask |= 1u16 << idx;
        }
        let base = BookUpdateView::MIN_BYTES + idx * 16;
        write_bytes_at(dst, base, &level.price.to_le_bytes());
        write_bytes_at(dst, base + 8, &level.qty.to_le_bytes());
    }
    write_bytes_at(dst, 6, &mask.to_le_bytes());
    true
}

/// `Indicator`（`event_type = 4`、最小長 24B）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Indicator {
    pub instrument_id: u32,
    pub indicator_id: u32,
    pub value: i64,
    pub value_scale_exp: i32,
    pub period: u32,
}

impl Indicator {
    pub const MIN_BYTES: usize = 24;

    #[inline]
    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() < Self::MIN_BYTES {
            return None;
        }
        Some(Self {
            instrument_id: read_u32_le(src, 0)?,
            indicator_id: read_u32_le(src, 4)?,
            value: read_i64_le(src, 8)?,
            value_scale_exp: read_i32_le(src, 16)?,
            period: read_u32_le(src, 20)?,
        })
    }

    #[inline]
    pub fn encode_into(&self, dst: &mut [u8]) -> bool {
        if dst.len() < Self::MIN_BYTES {
            return false;
        }
        dst.fill(0);
        write_bytes_at(dst, 0, &self.instrument_id.to_le_bytes());
        write_bytes_at(dst, 4, &self.indicator_id.to_le_bytes());
        write_bytes_at(dst, 8, &self.value.to_le_bytes());
        write_bytes_at(dst, 16, &self.value_scale_exp.to_le_bytes());
        write_bytes_at(dst, 20, &self.period.to_le_bytes());
        true
    }
}

/// `Timer`（`event_type = 5`、最小長 16B）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Timer {
    pub timer_id: u64,
    pub user_data: u64,
}

impl Timer {
    pub const MIN_BYTES: usize = 16;

    #[inline]
    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() < Self::MIN_BYTES {
            return None;
        }
        Some(Self {
            timer_id: read_u64_le(src, 0)?,
            user_data: read_u64_le(src, 8)?,
        })
    }

    #[inline]
    pub fn encode_into(&self, dst: &mut [u8]) -> bool {
        if dst.len() < Self::MIN_BYTES {
            return false;
        }
        dst.fill(0);
        write_bytes_at(dst, 0, &self.timer_id.to_le_bytes());
        write_bytes_at(dst, 8, &self.user_data.to_le_bytes());
        true
    }
}

/// `OrderAck`（`event_type = 17`、最小長 24B）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OrderAck {
    pub action_id: u64,
    pub instrument_id: u32,
    pub ack_status: u8,
    pub reason_code: i32,
}

impl OrderAck {
    pub const MIN_BYTES: usize = 24;

    #[inline]
    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() < Self::MIN_BYTES {
            return None;
        }
        Some(Self {
            action_id: read_u64_le(src, 0)?,
            instrument_id: read_u32_le(src, 8)?,
            ack_status: *src.get(12)?,
            reason_code: read_i32_le(src, 16)?,
        })
    }

    #[inline]
    pub fn encode_into(&self, dst: &mut [u8]) -> bool {
        if dst.len() < Self::MIN_BYTES {
            return false;
        }
        dst.fill(0);
        write_bytes_at(dst, 0, &self.action_id.to_le_bytes());
        write_bytes_at(dst, 8, &self.instrument_id.to_le_bytes());
        if let Some(slot) = dst.get_mut(12) {
            *slot = self.ack_status;
        }
        write_bytes_at(dst, 16, &self.reason_code.to_le_bytes());
        true
    }
}

/// `Fill`（`event_type = 18`、最小長 40B）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Fill {
    pub action_id: u64,
    pub instrument_id: u32,
    pub side: i8,
    pub fill_price: i64,
    pub fill_qty: i64,
    pub fee: i64,
}

impl Fill {
    pub const MIN_BYTES: usize = 40;

    /// `EK-DS-001` 2.4節に基づき復号する（`side == 0` は互換規則により `1` として正規化する）。
    #[inline]
    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() < Self::MIN_BYTES {
            return None;
        }
        let raw_side = *src.get(12)? as i8;
        let side = if raw_side == 0 { 1 } else { raw_side };
        Some(Self {
            action_id: read_u64_le(src, 0)?,
            instrument_id: read_u32_le(src, 8)?,
            side,
            fill_price: read_i64_le(src, 16)?,
            fill_qty: read_i64_le(src, 24)?,
            fee: read_i64_le(src, 32)?,
        })
    }

    #[inline]
    pub fn encode_into(&self, dst: &mut [u8]) -> bool {
        if dst.len() < Self::MIN_BYTES {
            return false;
        }
        dst.fill(0);
        write_bytes_at(dst, 0, &self.action_id.to_le_bytes());
        write_bytes_at(dst, 8, &self.instrument_id.to_le_bytes());
        if let Some(slot) = dst.get_mut(12) {
            *slot = self.side as u8;
        }
        write_bytes_at(dst, 16, &self.fill_price.to_le_bytes());
        write_bytes_at(dst, 24, &self.fill_qty.to_le_bytes());
        write_bytes_at(dst, 32, &self.fee.to_le_bytes());
        true
    }
}
