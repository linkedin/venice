//! Listeners for changes a metadata refresh observes in a store: its current version and its
//! store-level configuration.
//!
//! Register them with `AvroFastClient::register_version_switch_listener` and
//! `AvroFastClient::register_store_config_change_listener`, or on the
//! [`RequestBasedMetadata`](crate::meta::RequestBasedMetadata) directly.
//!
//! **Java**: `com.linkedin.venice.client.store.listeners`

use log::error;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, RwLock};

/// Where a store's reads are served from, for stores whose data is also written to an external
/// storage system.
///
/// **Java**: `com.linkedin.venice.meta.ExternalStorageReadMode`
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ExternalStorageReadMode {
    /// All reads are served from Venice. The default.
    #[default]
    VeniceOnly = 0,
    /// Reads go to both Venice and the external storage, whose results are only compared with
    /// Venice's.
    DualModeConsistencyCheck = 1,
    /// Reads go to both, and the first response is returned.
    DualModeEarlyReturn = 2,
    /// Reads of the store's data are served from the external storage.
    ExternalOnly = 3,
}

impl ExternalStorageReadMode {
    /// The mode with wire value `value`, or `None` for a value this client does not know.
    pub fn from_i32(value: i32) -> Option<Self> {
        match value {
            0 => Some(Self::VeniceOnly),
            1 => Some(Self::DualModeConsistencyCheck),
            2 => Some(Self::DualModeEarlyReturn),
            3 => Some(Self::ExternalOnly),
            _ => None,
        }
    }
}

/// Where a store version's data is persisted.
///
/// **Java**: `com.linkedin.venice.meta.StorageMode`
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum StorageMode {
    /// Venice storage only. The default.
    #[default]
    Internal = 0,
    /// Both Venice storage and the external storage.
    DualWrite = 1,
    /// The external storage only.
    External = 2,
}

impl StorageMode {
    /// The mode with wire value `value`, or `None` for a value this client does not know.
    pub fn from_i32(value: i32) -> Option<Self> {
        match value {
            0 => Some(Self::Internal),
            1 => Some(Self::DualWrite),
            2 => Some(Self::External),
            _ => None,
        }
    }
}

/// The store-level configuration a metadata refresh observed.
///
/// **Java**: `com.linkedin.venice.client.store.listeners.StoreConfigSnapshot`
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct StoreConfigSnapshot {
    pub(crate) batch_get_limit: i32,
    pub(crate) external_storage_read_mode: ExternalStorageReadMode,
    pub(crate) current_version_storage_mode: StorageMode,
}

impl StoreConfigSnapshot {
    /// The largest number of keys a batch get may ask for, as
    /// [`get_batch_get_limit`](crate::meta::RequestBasedMetadata::get_batch_get_limit) returns it.
    pub fn batch_get_limit(&self) -> i32 {
        self.batch_get_limit
    }

    /// Where the store's reads are served from. A value this client does not know is reported as
    /// [`ExternalStorageReadMode::VeniceOnly`].
    pub fn external_storage_read_mode(&self) -> ExternalStorageReadMode {
        self.external_storage_read_mode
    }

    /// The storage mode of the version the client is serving, which can lag behind the version
    /// the servers report as current until that version is ready. [`StorageMode::Internal`] when
    /// the servers do not report it or report a value this client does not know.
    pub fn current_version_storage_mode(&self) -> StorageMode {
        self.current_version_storage_mode
    }
}

/// Told when a metadata refresh switches the store's current version.
///
/// A listener runs after the refresh has committed the new version, so the metadata already
/// returns it, on the task doing the refresh: the task that called `start()` for the first
/// refresh, the client's background refresh task afterwards. Listeners run one after another and
/// should return quickly. A listener that panics is logged, and the other listeners still run.
///
/// Implemented for closures taking `(previous_version, new_version)`.
///
/// **Java**: `com.linkedin.venice.client.store.listeners.StoreVersionSwitchListener`
pub trait StoreVersionSwitchListener: Send + Sync {
    /// `previous_version` is `-1` for the first refresh after `start()`. `new_version` is `0`
    /// when the store has no current version yet.
    fn on_version_switch(&self, previous_version: i32, new_version: i32);
}

impl<F> StoreVersionSwitchListener for F
where
    F: Fn(i32, i32) + Send + Sync,
{
    fn on_version_switch(&self, previous_version: i32, new_version: i32) {
        self(previous_version, new_version)
    }
}

/// Told when a metadata refresh observes a change in the store-level configuration, the
/// [`StoreConfigSnapshot`].
///
/// Runs like a [`StoreVersionSwitchListener`], after the one for a version switch the same
/// refresh made, and only when the snapshot differs from the previous refresh's.
///
/// Implemented for closures taking `(previous, current)`.
///
/// **Java**: `com.linkedin.venice.client.store.listeners.StoreConfigChangeListener`
pub trait StoreConfigChangeListener: Send + Sync {
    /// `previous` is `None` for the first refresh after `start()`.
    fn on_store_config_change(
        &self,
        previous: Option<&StoreConfigSnapshot>,
        current: &StoreConfigSnapshot,
    );
}

impl<F> StoreConfigChangeListener for F
where
    F: Fn(Option<&StoreConfigSnapshot>, &StoreConfigSnapshot) + Send + Sync,
{
    fn on_store_config_change(
        &self,
        previous: Option<&StoreConfigSnapshot>,
        current: &StoreConfigSnapshot,
    ) {
        self(previous, current)
    }
}

/// What a successful refresh changed, for the listeners to be told once the refresh is over.
#[derive(Debug, Default)]
pub(crate) struct StoreChanges {
    /// `(previous_version, new_version)` when the refresh switched the current version.
    pub(crate) version_switch: Option<(i32, i32)>,
    /// `(previous, current)` when the snapshot changed.
    pub(crate) store_config_change: Option<(Option<StoreConfigSnapshot>, StoreConfigSnapshot)>,
}

/// The listeners registered for one store.
///
/// **Java**: `AbstractStoreMetadata.versionSwitchListeners` and `storeConfigChangeListeners`
#[derive(Default)]
pub(crate) struct StoreListeners {
    version_switch: RwLock<Vec<Arc<dyn StoreVersionSwitchListener>>>,
    store_config_change: RwLock<Vec<Arc<dyn StoreConfigChangeListener>>>,
}

impl StoreListeners {
    /// Add `listener`, unless it is registered already.
    pub(crate) fn register_version_switch(&self, listener: Arc<dyn StoreVersionSwitchListener>) {
        let mut listeners = self
            .version_switch
            .write()
            .unwrap_or_else(|e| e.into_inner());
        if !listeners.iter().any(|l| Arc::ptr_eq(l, &listener)) {
            listeners.push(listener);
        }
    }

    /// Add `listener`, unless it is registered already.
    pub(crate) fn register_store_config_change(
        &self,
        listener: Arc<dyn StoreConfigChangeListener>,
    ) {
        let mut listeners = self
            .store_config_change
            .write()
            .unwrap_or_else(|e| e.into_inner());
        if !listeners.iter().any(|l| Arc::ptr_eq(l, &listener)) {
            listeners.push(listener);
        }
    }

    /// Tell the listeners about `changes`: the version switch first, then the configuration
    /// change, each listener in registration order.
    ///
    /// Runs the listeners registered when it starts, without holding a lock, so a listener can
    /// register another one; that one is told about later changes.
    pub(crate) fn notify(&self, store_name: &str, changes: StoreChanges) {
        if let Some((previous, new)) = changes.version_switch {
            let listeners = self
                .version_switch
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            for listener in listeners {
                // **Java**: fireVersionSwitch catches and logs a listener's Throwable.
                if catch_unwind(AssertUnwindSafe(|| {
                    listener.on_version_switch(previous, new)
                }))
                .is_err()
                {
                    error!(
                        "Store {store_name} version-switch listener panicked on transition {previous} -> {new}"
                    );
                }
            }
        }
        if let Some((previous, current)) = changes.store_config_change {
            let listeners = self
                .store_config_change
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            for listener in listeners {
                if catch_unwind(AssertUnwindSafe(|| {
                    listener.on_store_config_change(previous.as_ref(), &current)
                }))
                .is_err()
                {
                    error!(
                        "Store {store_name} store-config-change listener panicked on transition \
                         {previous:?} -> {current:?}"
                    );
                }
            }
        }
    }
}
