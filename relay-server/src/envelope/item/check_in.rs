//! CheckInItem APIs and accounting.

use super::{CheckInItem, ItemCount};
use crate::envelope::{ItemHeaderKey, RejectionQuantities};
use crate::managed::{Counted, Quantities};
use relay_monitors::slugify_monitor_slug;
use relay_quotas::{DataCategory, Dimension, DimensionMap};
use smallvec::smallvec;

impl Counted for CheckInItem {
    fn quantities(&self) -> Quantities {
        smallvec![(
            DataCategory::Monitor,
            self.item_count().unwrap_or(1) as usize,
        )]
    }
}

impl RejectionQuantities for CheckInItem {}

impl CheckInItem {
    pub fn check_in_slug(&self) -> Option<String> {
        self.data()
            .headers()
            .get::<String>(ItemHeaderKey::CheckInSlug)
            .map(|s| slugify_monitor_slug(&s))
    }

    pub fn environment(&self) -> Option<String> {
        self.data()
            .headers()
            .get::<String>(ItemHeaderKey::CheckInEnvironment)
    }

    pub fn dimensions(&self) -> Option<DimensionMap> {
        let slug = self.check_in_slug()?;
        let env = self.environment()?;
        Some(DimensionMap::from([
            (Dimension::CheckInSlug, slug),
            (Dimension::CheckInEnvironment, env),
        ]))
    }
}
