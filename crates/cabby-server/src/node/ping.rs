//! The timestamp of server pings (upstream `newPingMessage`).

use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The unit of a ping's timestamp (`ping_timestamp_precision`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum PingPrecision {
    /// Seconds: the default, and what upstream uses for any other value.
    #[default]
    Sec,
    /// `ms`.
    Milli,
    /// `ns`.
    Nano,
}

impl PingPrecision {
    /// The precision `format` names, as upstream reads it: `ms`, `ns`, and
    /// seconds for anything else.
    pub fn parse(format: &str) -> Self {
        match format {
            "ms" => Self::Milli,
            "ns" => Self::Nano,
            _ => Self::Sec,
        }
    }

    /// The timestamp of a ping sent `since_epoch` after the Unix epoch.
    pub(super) fn timestamp(self, since_epoch: Duration) -> u64 {
        match self {
            Self::Sec => since_epoch.as_secs(),
            // The low 64 bits, as upstream's `int64` holds them.
            Self::Milli => since_epoch.as_millis() as u64,
            Self::Nano => since_epoch.as_nanos() as u64,
        }
    }

    /// The timestamp of a ping sent now.
    pub(super) fn now(self) -> u64 {
        self.timestamp(SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default())
    }
}

impl From<&str> for PingPrecision {
    fn from(format: &str) -> Self {
        Self::parse(format)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_precision_is_one_byte_and_read_as_upstream_reads_it() {
        assert_eq!(1, std::mem::size_of::<PingPrecision>());
        for (format, precision) in [
            ("s", PingPrecision::Sec),
            ("", PingPrecision::Sec),
            ("ms", PingPrecision::Milli),
            ("ns", PingPrecision::Nano),
            ("MS", PingPrecision::Sec),
            ("us", PingPrecision::Sec),
        ] {
            assert_eq!(precision, PingPrecision::parse(format), "{format:?}");
            assert_eq!(precision, PingPrecision::from(format), "{format:?}");
        }
    }

    #[test]
    fn a_timestamp_is_in_the_unit_of_its_precision() {
        let at = Duration::new(1_766_282_424, 987_654_321);
        assert_eq!(1_766_282_424, PingPrecision::Sec.timestamp(at));
        assert_eq!(1_766_282_424_987, PingPrecision::Milli.timestamp(at));
        assert_eq!(1_766_282_424_987_654_321, PingPrecision::Nano.timestamp(at));
        let before = PingPrecision::Sec.now();
        assert!((before..=before + 1).contains(&(PingPrecision::Milli.now() / 1000)));
    }
}
