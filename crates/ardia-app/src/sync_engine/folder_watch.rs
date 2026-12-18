use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;

use super::SyncEngine;
use crate::coordinator::AppCoordinator;
use crate::folder_watch::FolderWatcher;

#[derive(Default)]
struct WatchState {
    watcher: Option<Arc<FolderWatcher>>,
    watched: Option<String>,
    retry_on_install: bool,
    closed: bool,
}

#[derive(Clone, Default)]
pub(crate) struct SyncFolderWatch {
    inner: Arc<Mutex<WatchState>>,
}

pub(crate) struct StopHandle(Arc<Mutex<WatchState>>);

impl SyncFolderWatch {
    pub(crate) fn start(&self, engine: &Arc<SyncEngine>) {
        if self.inner.lock().closed {
            return;
        }
        let weak = Arc::downgrade(engine);
        let watcher = Arc::new(FolderWatcher::with_changed_paths(
            Duration::from_millis(50),
            Box::new(move |paths| {
                if let Some(engine) = weak.upgrade() {
                    engine.note_folder_changed_paths(&paths);
                }
            }),
        ));
        self.register(watcher, engine.watched_folder(), true);
    }

    fn register(&self, watcher: Arc<FolderWatcher>, target: Option<String>, cold: bool) {
        let mut ready = WatchState {
            watcher: Some(watcher),
            ..Default::default()
        };
        let requested = target.is_some();
        Self::watch_target(&mut ready, target);
        ready.retry_on_install = cold && requested && ready.watched.is_none();
        let mut state = self.inner.lock();
        if !state.closed {
            *state = ready;
        }
    }

    pub(super) fn installed(coordinator: &AppCoordinator, engine: &Arc<SyncEngine>) {
        let watch = coordinator.bridge.lock().sync_init.folder_watch.clone();
        let _ = watch.retry_after_install(engine);
    }

    fn retry_after_install(&self, engine: &Arc<SyncEngine>) -> Option<std::thread::JoinHandle<()>> {
        let mut state = self.inner.lock();
        if state.closed || !std::mem::take(&mut state.retry_on_install) || state.watched.is_some() {
            return None;
        }
        let watcher = state.watcher.clone()?;
        let watch = self.clone();
        let engine = engine.clone();
        let carried = crate::counted::carried();
        let spawned = std::thread::Builder::new()
            .name("ardia-sync-watch".into())
            .spawn(move || {
                let _counting = carried.enter();
                if watch.inner.lock().closed {
                    return;
                }
                let target = engine.watched_folder();
                watch.register(watcher, target.clone(), false);
                if engine.watched_folder() != target {
                    Self::sync_inner(&watch.inner, &engine);
                }
            });
        match spawned {
            Ok(retry) => {
                state.watcher = None;
                Some(retry)
            }
            Err(problem) => {
                log::warn!("[sync] couldn't retry the folder watch in the background: {problem}");
                None
            }
        }
    }

    pub(crate) fn sync_coordinator(coordinator: &AppCoordinator, engine: &SyncEngine) {
        let inner = {
            let bridge = coordinator.bridge.lock();
            if bridge.sync_init.closed {
                return;
            }
            bridge.sync_init.folder_watch.inner.clone()
        };
        Self::sync_inner(&inner, engine);
    }

    fn sync_inner(inner: &Mutex<WatchState>, engine: &SyncEngine) {
        let target = engine.watched_folder();
        Self::watch_target(&mut inner.lock(), target);
    }

    fn watch_target(state: &mut WatchState, target: Option<String>) {
        if state.closed {
            return;
        }
        let Some(watcher) = state.watcher.as_ref() else {
            return;
        };
        if state.watched == target && (target.is_none() || watcher.watching()) {
            return;
        }
        if state.watched.is_some() && state.watched != target {
            watcher.stop();
            state.watched = None;
        }
        if let Some(path) = target {
            watcher.watch(vec![path.clone()]);
            if watcher.watching() {
                state.watched = Some(path);
            }
        }
    }

    #[cfg(test)]
    pub(super) fn watched(&self) -> Option<String> {
        self.inner.lock().watched.clone()
    }

    pub(crate) fn stop_handle(&self) -> StopHandle {
        StopHandle(self.inner.clone())
    }

    pub(crate) fn stop(handle: StopHandle) {
        let mut state = handle.0.lock();
        state.closed = true;
        state.watched = None;
        if let Some(watcher) = state.watcher.take() {
            watcher.stop();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    fn test_engine(
        data: &std::path::Path,
        name: &str,
    ) -> (Arc<ardia_state::BrowserStore>, Arc<SyncEngine>) {
        let state = ardia_state::BrowserState::from_session(
            ardia_state::persistence::session::SessionData::fresh(
                ardia_state::persistence::session::LoadOptions::default(),
            ),
            1_795_000_000_000,
        );
        let store = Arc::new(ardia_state::BrowserStore::in_memory(
            state,
            ardia_state::ids::IdGen::with_launch(name),
        ));
        let engine = SyncEngine::with_parts(
            data,
            true,
            store.clone(),
            None,
            Box::new(crate::sync_engine::keys::FileKeyStore::new(data)),
            Arc::new(crate::sync_engine::vault::PlainFolders),
            name.into(),
            Default::default(),
        );
        engine.prepare();
        (store, engine)
    }

    #[cfg(unix)]
    #[test]
    fn sync_folder_watch_delivers_external_file_events_to_sync_engine() {
        let data_a = tempfile::tempdir().unwrap();
        let data_b = tempfile::tempdir().unwrap();
        let sync_dir = tempfile::tempdir().unwrap();
        let folder = sync_dir.path().join("Ardia Sync");
        let folder_str = folder.to_string_lossy().into_owned();
        let (store_a, engine_a) = test_engine(data_a.path(), "Sender");
        let (store_b, engine_b) = test_engine(data_b.path(), "Receiver");
        let profile = ardia_state::ProfileId::new("default");
        store_b
            .dispatch(ardia_state::actions::Action::OpenWindow {
                profile: Some(profile.clone()),
                url: Some("https://start.example/".into()),
                frame: None,
                kind: ardia_state::windows::WindowKind::Main,
            })
            .unwrap();
        engine_a.turn_on(&folder_str).unwrap();
        engine_a.run_cycle_now(false, false);
        let words = engine_a.recovery_words().unwrap().join(" ");
        engine_b.enter_phrase(&folder_str, &words).unwrap();
        engine_b.run_cycle_now(false, false);
        engine_a.run_cycle_now(false, false);
        engine_b.run_cycle_now(false, false);
        engine_a.run_cycle_now(false, false);

        let watch = SyncFolderWatch::default();
        watch.start(&engine_b);
        assert_eq!(watch.watched().as_deref(), Some(folder_str.as_str()));
        assert!(watch.retry_after_install(&engine_b).is_none());
        engine_b.start_loop();

        let target_device = engine_b
            .published()
            .view
            .devices
            .iter()
            .find(|d| d.current)
            .expect("receiver device id")
            .id
            .clone();
        store_a
            .dispatch(ardia_state::actions::Action::OpenWindow {
                profile: Some(profile),
                url: Some("https://folder-watch-e2e.example/".into()),
                frame: None,
                kind: ardia_state::windows::WindowKind::Main,
            })
            .unwrap();
        let tab = store_a
            .snapshot()
            .tabs
            .values()
            .find(|t| t.url == "https://folder-watch-e2e.example/")
            .expect("sender tab")
            .id
            .clone();
        assert!(engine_a.send_tab(&tab, &target_device));
        engine_a.run_cycle_now(false, false);

        let arrived = || {
            store_b
                .snapshot()
                .tabs
                .values()
                .any(|t| t.url == "https://folder-watch-e2e.example/")
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while std::time::Instant::now() < deadline && !arrived() {
            std::thread::sleep(Duration::from_millis(25));
        }
        assert!(arrived());
        let _ = engine_b.shutdown_by(std::time::Instant::now() + Duration::from_secs(2));
        SyncFolderWatch::stop(watch.stop_handle());
        SyncFolderWatch::sync_inner(&watch.inner, &engine_b);
        watch.start(&engine_b);
        assert!(watch.watched().is_none() && watch.inner.lock().watcher.is_none());
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn install_retries_a_failed_initial_stream_once_without_a_status_change() {
        let data = tempfile::tempdir().unwrap();
        let folder = tempfile::tempdir().unwrap();
        std::fs::write(
            data.path().join("sync.json"),
            serde_json::json!({"v": 1, "enabled": true, "folder": folder.path(), "deviceId": "dev-1"})
                .to_string(),
        )
        .unwrap();
        let (_store, engine) = test_engine(data.path(), "Retry");
        let watch = SyncFolderWatch::default();
        let watcher = Arc::new(FolderWatcher::with_changed_paths(
            Duration::from_millis(25),
            Box::new(|_| {}),
        ));
        watcher.refuse_streams(true);
        watch.register(watcher.clone(), engine.watched_folder(), true);
        assert!(watch.watched().is_none());
        watcher.refuse_streams(false);
        let retry = watch
            .retry_after_install(&engine)
            .expect("failed cold watch");
        assert!(watch.retry_after_install(&engine).is_none());
        retry.join().unwrap();
        assert_eq!(watch.watched().as_deref(), folder.path().to_str());
        assert!(watcher.watching());
        assert!(watch.retry_after_install(&engine).is_none());
        SyncFolderWatch::stop(watch.stop_handle());
        assert!(!watcher.watching());
    }

    #[cfg(unix)]
    #[test]
    fn disabled_sync_does_not_schedule_a_watch_retry() {
        let data = tempfile::tempdir().unwrap();
        let (_store, engine) = test_engine(data.path(), "Disabled");
        let watch = SyncFolderWatch::default();
        watch.start(&engine);
        assert!(watch.watched().is_none());
        assert!(watch.retry_after_install(&engine).is_none());
        SyncFolderWatch::stop(watch.stop_handle());
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn failed_switch_to_a_new_folder_drops_the_old_stream_and_retries() {
        let old_dir = tempfile::tempdir().unwrap();
        let new_dir = tempfile::tempdir().unwrap();
        let old_folder = old_dir.path().to_string_lossy().into_owned();
        let new_folder = new_dir.path().to_string_lossy().into_owned();
        let watcher = Arc::new(FolderWatcher::with_changed_paths(
            Duration::from_millis(25),
            Box::new(|_| {}),
        ));
        let watch = SyncFolderWatch::default();
        watch.inner.lock().watcher = Some(watcher.clone());

        SyncFolderWatch::watch_target(&mut watch.inner.lock(), Some(old_folder.clone()));
        assert_eq!(watch.watched().as_deref(), Some(old_folder.as_str()));
        assert!(watcher.watching());

        watcher.refuse_streams(true);
        SyncFolderWatch::watch_target(&mut watch.inner.lock(), Some(new_folder.clone()));
        assert!(watch.watched().is_none());
        assert!(!watcher.watching());

        watcher.refuse_streams(false);
        SyncFolderWatch::watch_target(&mut watch.inner.lock(), Some(new_folder.clone()));
        assert_eq!(watch.watched().as_deref(), Some(new_folder.as_str()));
        assert!(watcher.watching());
        watcher.stop();
    }

    #[test]
    fn folder_watcher_with_changed_paths_reports_actual_file_paths() {
        let dir = tempfile::tempdir().unwrap();
        let watched = dir.path().to_string_lossy().into_owned();
        let (tx, rx) = std::sync::mpsc::channel();
        let watcher = FolderWatcher::with_changed_paths(
            Duration::from_millis(25),
            Box::new(move |paths| {
                let _ = tx.send(paths);
            }),
        );
        watcher.watch(vec![watched]);
        let probe = dir.path().join("changed-file.nns");
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut saw_file = false;
        while std::time::Instant::now() < deadline {
            std::fs::write(&probe, b"payload").unwrap();
            if let Ok(paths) = rx.recv_timeout(Duration::from_millis(100))
                && paths.iter().any(|p| p.ends_with("changed-file.nns"))
            {
                saw_file = true;
                break;
            }
        }
        watcher.stop();
        assert!(saw_file, "changed-paths watcher must deliver file names");
    }
}
