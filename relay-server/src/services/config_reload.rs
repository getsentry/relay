use std::sync::Arc;

use relay_config::Config;
#[cfg(feature = "processing")]
use relay_kafka::KafkaClient;
use relay_system::{Receiver, Service};

use crate::statsd::RelayCounters;

/// Service which watches for configuration changes and reloads the config.
pub struct ConfigReloadService {
    config: Arc<Config>,
    /// The store's Kafka client, when this Relay produces to Kafka.
    ///
    /// Every topic's producer takes its new broker settings from here.
    #[cfg(feature = "processing")]
    kafka_client: Option<Arc<KafkaClient>>,
    /// The Kafka config blob last handed to the producers.
    #[cfg(feature = "processing")]
    kafka_config_blob: Option<Vec<u8>>,
}

impl ConfigReloadService {
    pub fn new(
        config: Arc<Config>,
        #[cfg(feature = "processing")] kafka_client: Option<Arc<KafkaClient>>,
    ) -> Self {
        Self {
            config,
            #[cfg(feature = "processing")]
            kafka_client,
            #[cfg(feature = "processing")]
            kafka_config_blob: None,
        }
    }

    /// Hands the Kafka config to producers that can swap their client, if it changed.
    #[cfg(feature = "processing")]
    fn push_kafka_config(&mut self) {
        let Some(client) = &self.kafka_client else {
            return;
        };

        let blob = match self.config.current().kafka_config_blob() {
            Ok(blob) => blob,
            Err(error) => {
                relay_log::error!(
                    error = error.as_ref() as &dyn std::error::Error,
                    "could not load the kafka config blob",
                );
                return;
            }
        };

        if self.kafka_config_blob.as_ref() != Some(&blob) {
            client.push_kafka_config(&blob);
            self.kafka_config_blob = Some(blob);
        }
    }

    async fn handle_reload(&mut self) {
        let config = Arc::clone(&self.config);
        let reload = tokio::task::spawn_blocking(move || config.reload()).await;

        match reload {
            Err(err) => {
                relay_log::warn!(
                    error = &err as &dyn std::error::Error,
                    "failed to reload the configuration"
                );
            }
            Ok(Err(err)) => {
                relay_log::warn!(
                    error = err.as_ref() as &dyn std::error::Error,
                    "failed to reload the configuration"
                );
            }
            Ok(Ok(true)) => {
                relay_statsd::metric!(counter(RelayCounters::ConfigReload) += 1);
                relay_log::info!("configuration reloaded!");
                // `reload` reports any reloadable change, so this also fires for one that
                // left the Kafka config alone. Unchanged blobs are not pushed.
                #[cfg(feature = "processing")]
                self.push_kafka_config();
            }
            Ok(Ok(false)) => {
                // A blob from a file changes without Relay's config changing.
                #[cfg(feature = "processing")]
                if self.config.current().kafka_config_blob_path().is_some() {
                    self.push_kafka_config();
                }
            }
        }
    }
}

impl Service for ConfigReloadService {
    type Interface = ();

    async fn run(mut self, mut rx: Receiver<Self::Interface>) {
        let Some(interval) = self.config.current().config_reload_interval() else {
            // No interval -> nothing to do.
            return;
        };

        relay_log::info!("watching for configuration changes every {interval:?}");

        loop {
            tokio::select! {
                _ = tokio::time::sleep(interval) => self.handle_reload().await,
                None = rx.recv() => break,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::time::Duration;

    use super::*;

    /// Writes a new config with the specified `max_memory_bytes` and atomically replaces
    /// the old config with the new one using a rename.
    fn write_config_atomic(dir: &Path, max_memory_bytes: &str) {
        let tmp = dir.join("config.yml.tmp");
        let config = format!(
            r#"
relay:
  config_reload_interval: 0
health:
  max_memory_bytes: {max_memory_bytes}
"#
        );
        std::fs::write(&tmp, config).unwrap();
        std::fs::rename(&tmp, dir.join("config.yml")).unwrap();
    }

    async fn wait_for_reload(config: &Config, expected: u64) -> bool {
        for _ in 0..100 {
            if config.current().health_max_memory_watermark_bytes() == expected {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        config.current().health_max_memory_watermark_bytes() == expected
    }

    #[tokio::test(start_paused = true)]
    async fn test_shutdown_on_channel_close() {
        let dir = tempfile::tempdir().unwrap();
        write_config_atomic(dir.path(), "1000");
        let config = Arc::new(Config::from_path(dir.path()).unwrap());
        let service = ConfigReloadService::new(
            config,
            #[cfg(feature = "processing")]
            None,
        );
        let (addr, rx) = relay_system::channel(ConfigReloadService::name());
        let mut run = std::pin::pin!(service.run(rx));
        assert!(futures::poll!(&mut run).is_pending());

        drop(addr);
        assert!(futures::poll!(&mut run).is_ready());
    }

    #[tokio::test]
    async fn test_reload_atomic_replace() {
        relay_test::setup();

        let dir = tempfile::tempdir().unwrap();
        write_config_atomic(dir.path(), "1000");

        let config = Arc::new(Config::from_path(dir.path()).unwrap());

        let service = ConfigReloadService::new(
            config.clone(),
            #[cfg(feature = "processing")]
            None,
        );
        let _addr = service.start_detached();

        write_config_atomic(dir.path(), "2000");
        assert!(wait_for_reload(&config, 2000).await);

        write_config_atomic(dir.path(), "3000");
        assert!(wait_for_reload(&config, 3000).await);
    }

    #[tokio::test]
    async fn test_reload_file_reference_changes() {
        relay_test::setup();

        let dir = tempfile::tempdir().unwrap();
        let ref_file = dir.path().join("ref.value");
        write_config_atomic(dir.path(), &format!("${{file:{}}}", ref_file.display()));
        std::fs::write(&ref_file, b"1000").unwrap();

        let config = Arc::new(Config::from_path(dir.path()).unwrap());

        let service = ConfigReloadService::new(
            config.clone(),
            #[cfg(feature = "processing")]
            None,
        );
        let _addr = service.start_detached();

        std::fs::write(&ref_file, b"2000").unwrap();
        assert!(wait_for_reload(&config, 2000).await);

        std::fs::write(&ref_file, b"3000").unwrap();
        assert!(wait_for_reload(&config, 3000).await);
    }
}
