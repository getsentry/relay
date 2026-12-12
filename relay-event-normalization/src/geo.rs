use std::fmt;
use std::net::IpAddr;
use std::path::Path;
use std::sync::Arc;

use maxminddb::geoip2;
use relay_common::time::UnixTimestamp;
use relay_event_schema::protocol::Geo;
use relay_protocol::Annotated;
use serde::Deserialize;

#[cfg(feature = "mmap")]
type ReaderType = maxminddb::Mmap;

#[cfg(not(feature = "mmap"))]
type ReaderType = Vec<u8>;

/// An error opening or querying a MaxMind database.
pub type GeoIpError = maxminddb::MaxMindDbError;

/// The record to decode and the Relay fields to take from it.
pub trait Edition: Default {
    /// Configuration key that selects this reader's database.
    const CONFIG_KEY: &'static str;
    /// Known incompatible MaxMind editions. Other providers may use their own type names.
    const INCOMPATIBLE_TYPES: &'static [&'static str];

    type Record<'db>: Deserialize<'db>;
    type Fields<'db>;

    fn fields<'db>(&self, record: Self::Record<'db>) -> Option<Self::Fields<'db>>;
}

/// A local MaxMind database. Clones share the same reader.
#[derive(Clone, Default)]
pub struct Lookup<E> {
    reader: Option<Arc<maxminddb::Reader<ReaderType>>>,
    edition: E,
}

impl<E: Edition> Lookup<E> {
    /// Opens a local MMDB file.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, GeoIpError> {
        let path = path.as_ref();
        #[cfg(feature = "mmap")]
        // The updater replaces the file by rename. A reader keeps its original mapping.
        let reader = unsafe { maxminddb::Reader::open_mmap(path)? };
        #[cfg(not(feature = "mmap"))]
        let reader = maxminddb::Reader::open_readfile(path)?;
        let database_type = reader.metadata().database_type.as_str();
        if E::INCOMPATIBLE_TYPES.contains(&database_type) {
            relay_log::warn!(
                path = %path.display(),
                database_type,
                setting = E::CONFIG_KEY,
                "GeoIP database type is incompatible with the configured lookup"
            );
        }
        Ok(Self {
            reader: Some(Arc::new(reader)),
            edition: E::default(),
        })
    }

    /// Creates a lookup without a database.
    pub fn empty() -> Self {
        Self::default()
    }

    /// Unix timestamp when the database was built.
    pub fn build_epoch(&self) -> Option<UnixTimestamp> {
        Some(UnixTimestamp::from_secs(
            self.reader.as_ref()?.metadata().build_epoch,
        ))
    }

    /// Looks up an IP and decodes this edition's record.
    pub fn try_lookup(&self, ip: IpAddr) -> Result<Option<E::Fields<'_>>, GeoIpError> {
        let Some(reader) = &self.reader else {
            return Ok(None);
        };
        Ok(reader
            .lookup(ip)?
            .decode::<E::Record<'_>>()?
            .and_then(|record| self.edition.fields(record)))
    }

    /// Like [`Self::try_lookup`], but swallows errors.
    pub fn lookup(&self, ip: IpAddr) -> Option<E::Fields<'_>> {
        self.try_lookup(ip).ok().flatten()
    }
}

impl<E> fmt::Debug for Lookup<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lookup")
            .field("loaded", &self.reader.is_some())
            .finish()
    }
}

/// Reader for city and country lookups.
pub type CityLookup = Lookup<City>;

#[derive(Clone, Default)]
pub struct City;

impl Edition for City {
    const CONFIG_KEY: &'static str = "geoip.city_path";
    const INCOMPATIBLE_TYPES: &'static [&'static str] = &["GeoLite2-ASN", "GeoIP2-ISP"];

    type Record<'db> = geoip2::City<'db>;
    type Fields<'db> = Geo;

    fn fields<'db>(&self, city: Self::Record<'db>) -> Option<Self::Fields<'db>> {
        Some(Geo {
            country_code: Annotated::from(city.country.iso_code.map(String::from)),
            city: Annotated::from(city.city.names.english.map(String::from)),
            subdivision: Annotated::from(
                city.subdivisions
                    .first()
                    .and_then(|subdivision| subdivision.names.english.map(String::from)),
            ),
            region: Annotated::from(city.country.names.english.map(String::from)),
            ..Default::default()
        })
    }
}

/// Reader for client autonomous system lookups.
pub type AsnLookup = Lookup<Asn>;

#[derive(Clone, Default)]
pub struct Asn;

impl Edition for Asn {
    const CONFIG_KEY: &'static str = "geoip.asn_path";
    const INCOMPATIBLE_TYPES: &'static [&'static str] = &[
        "GeoIP2-City",
        "GeoLite2-City",
        "GeoIP2-Enterprise",
        "GeoIP2-Country",
        "GeoLite2-Country",
    ];

    type Record<'db> = geoip2::Asn<'db>;
    type Fields<'db> = (u32, Option<&'db str>);

    fn fields<'db>(&self, record: Self::Record<'db>) -> Option<Self::Fields<'db>> {
        Some((
            record.autonomous_system_number?,
            record.autonomous_system_organization,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    #[test]
    fn test_asn_lookup() {
        let path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../tests/fixtures/GeoLite2-ASN-Test.mmdb");
        let lookup = AsnLookup::open(path).unwrap();

        assert_eq!(
            lookup.try_lookup("1.0.0.1".parse().unwrap()).unwrap(),
            Some((15169, Some("Google Inc.")))
        );
        assert_eq!(
            lookup.try_lookup("192.0.2.1".parse().unwrap()).unwrap(),
            None
        );
    }
}
