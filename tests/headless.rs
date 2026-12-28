//! End-to-end headless NSH integration tests covering both JS/QuickJS module
//! consumption (`import { OpenDAL } from "nsh-opendal"`) and Rust components.

#![cfg(any(feature = "memory", feature = "fs"))]

#[cfg(feature = "memory")]
use nsh_core::{
    element::{EngineContext, Root},
    prelude::*,
};
use nsh_engine::{Bundle, EngineConfig};
#[cfg(feature = "memory")]
use nsh_opendal::opendal::raw::{
    BoxedFuture, Layer, OpCompose, OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename,
    OpRestore, OpStat, OpWrite, RpCreateDir, RpPresign, RpRename, RpRestore, RpStat, ServiceDyn,
    ServiceInfo, Servicer, oio,
};
#[cfg(feature = "memory")]
use nsh_opendal::opendal::{Capability, Hints, OperationContext};
#[cfg(feature = "memory")]
use nsh_opendal::{NamedOperators, opendal, register_named, unregister_named};
use nsh_testing::Headless;

#[cfg(all(feature = "memory", feature = "fs"))]
mod gate {
    use std::collections::HashMap;
    use std::fmt;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, LazyLock, Mutex};

    use nsh_core::element::{JsError, Later, class, module};
    use opendal::raw::*;
    use opendal::{Capability, Hints, Metadata, OperationContext, Result};

    pub(super) struct GateState {
        started: AtomicUsize,
        finished: AtomicUsize,
        dropped: AtomicUsize,
        progressed: AtomicUsize,
        blocked: AtomicBool,
        release: tokio::sync::watch::Sender<bool>,
        started_tx: tokio::sync::watch::Sender<usize>,
    }

    impl Default for GateState {
        fn default() -> Self {
            let (release, _) = tokio::sync::watch::channel(false);
            let (started_tx, _) = tokio::sync::watch::channel(0);
            Self {
                started: AtomicUsize::new(0),
                finished: AtomicUsize::new(0),
                dropped: AtomicUsize::new(0),
                progressed: AtomicUsize::new(0),
                blocked: AtomicBool::new(false),
                release,
                started_tx,
            }
        }
    }

    impl GateState {
        fn begin(self: &Arc<Self>) -> OpGuard {
            let started = self.started.fetch_add(1, Ordering::SeqCst) + 1;
            self.started_tx.send_replace(started);
            OpGuard {
                state: self.clone(),
                finished: false,
            }
        }

        async fn wait_if_blocked(&self) {
            if !self.blocked.load(Ordering::Acquire) {
                return;
            }
            let mut release = self.release.subscribe();
            while !*release.borrow() {
                if release.changed().await.is_err() {
                    return;
                }
            }
        }

        fn progress(&self) {
            self.progressed.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct OpGuard {
        state: Arc<GateState>,
        finished: bool,
    }

    impl OpGuard {
        fn complete(&mut self) {
            if !self.finished {
                self.finished = true;
                self.state.finished.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    impl Drop for OpGuard {
        fn drop(&mut self) {
            if !self.finished {
                self.state.dropped.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    pub(super) struct GateLayer {
        state: Arc<GateState>,
    }

    impl GateLayer {
        pub(super) fn new(state: Arc<GateState>) -> Self {
            Self { state }
        }
    }

    impl fmt::Debug for GateLayer {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("GateLayer").finish_non_exhaustive()
        }
    }

    impl Layer for GateLayer {
        fn apply_service(&self, inner: Servicer) -> Servicer {
            Arc::new(GateService {
                inner,
                state: self.state.clone(),
            })
        }
    }

    struct GateService {
        inner: Servicer,
        state: Arc<GateState>,
    }

    impl fmt::Debug for GateService {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("GateService")
                .field("inner", &self.inner)
                .finish_non_exhaustive()
        }
    }

    impl Service for GateService {
        type Reader = oio::Reader;
        type Writer = oio::Writer;
        type Lister = oio::Lister;
        type Deleter = oio::Deleter;
        type Copier = GateCopier;
        type Composer = oio::Composer;

        fn info(&self) -> ServiceInfo {
            self.inner.info_dyn()
        }

        fn capability(&self) -> Capability {
            self.inner.capability_dyn()
        }

        fn hints(&self) -> Hints {
            self.inner.hints_dyn()
        }

        async fn create_dir(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpCreateDir,
        ) -> Result<RpCreateDir> {
            self.inner.create_dir_dyn(ctx, path, args).await
        }

        async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
            let mut guard = self.state.begin();
            self.state.wait_if_blocked().await;
            self.state.progress();
            let result = self.inner.stat_dyn(ctx, path, args).await;
            guard.complete();
            result
        }

        fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<oio::Reader> {
            self.inner.read_dyn(ctx, path, args)
        }

        fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<oio::Writer> {
            self.inner.write_dyn(ctx, path, args)
        }

        fn delete(&self, ctx: &OperationContext) -> Result<oio::Deleter> {
            self.inner.delete_dyn(ctx)
        }

        fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<oio::Lister> {
            self.inner.list_dyn(ctx, path, args)
        }

        fn copy(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpCopy,
        ) -> Result<Self::Copier> {
            let inner = self.inner.copy_dyn(ctx, from, to, args)?;
            Ok(GateCopier {
                inner,
                state: self.state.clone(),
                guard: self.state.begin(),
            })
        }

        fn compose(
            &self,
            ctx: &OperationContext,
            to: &str,
            args: OpCompose,
        ) -> Result<oio::Composer> {
            self.inner.compose_dyn(ctx, to, args)
        }

        async fn rename(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpRename,
        ) -> Result<RpRename> {
            self.inner.rename_dyn(ctx, from, to, args).await
        }

        async fn restore(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpRestore,
        ) -> Result<RpRestore> {
            self.inner.restore_dyn(ctx, path, args).await
        }

        async fn presign(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpPresign,
        ) -> Result<RpPresign> {
            self.inner.presign_dyn(ctx, path, args).await
        }
    }

    struct GateCopier {
        inner: oio::Copier,
        state: Arc<GateState>,
        guard: OpGuard,
    }

    impl oio::Copy for GateCopier {
        async fn next(&mut self) -> Result<Option<usize>> {
            self.state.wait_if_blocked().await;
            self.state.progress();
            let result = self.inner.next_dyn().await;
            if result.is_err() {
                self.guard.complete();
            }
            result
        }

        async fn close(&mut self) -> Result<Metadata> {
            self.state.wait_if_blocked().await;
            self.state.progress();
            let result = self.inner.close_dyn().await;
            self.guard.complete();
            result
        }

        async fn abort(&mut self) -> Result<()> {
            self.inner.abort_dyn().await
        }
    }

    static GATES: LazyLock<Mutex<HashMap<String, Arc<GateState>>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    pub(super) fn insert(name: String, state: Arc<GateState>) {
        GATES
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .insert(name, state);
    }

    pub(super) fn remove(name: &str) {
        GATES
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .remove(name);
    }

    #[class]
    pub struct GateHandle {
        state: Arc<GateState>,
    }

    #[class]
    impl GateHandle {
        /// Number of stat/copy operations whose work future has started.
        pub fn started(&self) -> u64 {
            self.state.started.load(Ordering::SeqCst) as u64
        }

        /// Number of stat/copy operations whose work future completed.
        pub fn finished(&self) -> u64 {
            self.state.finished.load(Ordering::SeqCst) as u64
        }

        /// Number of stat/copy work futures dropped before completion.
        pub fn dropped(&self) -> u64 {
            self.state.dropped.load(Ordering::SeqCst) as u64
        }

        /// Number of stat/copy work futures that advanced to backend I/O.
        pub fn progressed(&self) -> u64 {
            self.state.progressed.load(Ordering::SeqCst) as u64
        }

        /// Blocks subsequent stat/copy work until [`Self::unblock`] is called.
        pub fn block(&self) {
            self.state.blocked.store(true, Ordering::Release);
            self.state.release.send_replace(false);
        }

        /// Allows stat/copy work to proceed again.
        pub fn unblock(&self) {
            self.state.blocked.store(false, Ordering::Release);
            self.state.release.send_replace(true);
        }

        /// Resolves once at least `count` stat/copy work futures have started.
        pub fn wait_started(&self, count: u64) -> Result<Later<()>, JsError> {
            let state = self.state.clone();
            let count = count as usize;
            Ok(Later::new(async move {
                loop {
                    if state.started.load(Ordering::SeqCst) >= count {
                        return Ok(());
                    }
                    let mut started = state.started_tx.subscribe();
                    if state.started.load(Ordering::SeqCst) >= count {
                        return Ok(());
                    }
                    if started.changed().await.is_err() {
                        return Err(JsError::Error("gate stopped".into()));
                    }
                }
            }))
        }
    }

    #[module]
    pub struct GateFixture;

    #[module]
    impl GateFixture {
        /// Returns the gate handle registered under `name`.
        pub fn handle(name: String) -> Result<GateHandle, JsError> {
            let state = GATES
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .get(&name)
                .cloned()
                .ok_or_else(|| JsError::Error(format!("unknown gate `{name}`")))?;
            Ok(GateHandle { state })
        }
    }
}

#[cfg(feature = "memory")]
fn start_js(code: &str) -> Headless {
    start_js_with_context(code, EngineContext::default())
}

#[cfg(feature = "memory")]
fn start_js_with_context(code: &str, context: EngineContext) -> Headless {
    let bundle = Bundle::source(code.to_owned());
    let mut config = EngineConfig::new(bundle);
    config.ui_sets.push(nsh_opendal::registry());
    config.context = context;
    let mut app = Headless::start(config).unwrap();
    app.first_render().unwrap();
    app
}

#[cfg(feature = "memory")]
fn memory_operator_with(value: &str) -> opendal::Operator {
    opendal::install_default();
    let op = opendal::Operator::via_iter("memory", std::iter::empty::<(String, String)>()).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(op.write("value.txt", value.to_owned()))
        .unwrap();
    op
}

/// Test layer that makes `read` and `list` fail with a temporary OpenDAL
/// `RateLimited` error, so the JS binding test reaches the real error
/// conversion path without network access.
#[cfg(feature = "memory")]
#[derive(Debug)]
struct RateLimitedLayer;

#[cfg(feature = "memory")]
impl Layer for RateLimitedLayer {
    fn apply_service(&self, srv: Servicer) -> Servicer {
        std::sync::Arc::new(RateLimitedService { inner: srv })
    }
}

#[cfg(feature = "memory")]
#[derive(Debug)]
struct RateLimitedService {
    inner: Servicer,
}

#[cfg(feature = "memory")]
impl ServiceDyn for RateLimitedService {
    fn info_dyn(&self) -> ServiceInfo {
        self.inner.info_dyn()
    }

    fn capability_dyn(&self) -> Capability {
        self.inner.capability_dyn()
    }

    fn hints_dyn(&self) -> Hints {
        self.inner.hints_dyn()
    }

    fn create_dir_dyn<'a>(
        &'a self,
        ctx: &'a OperationContext,
        path: &'a str,
        args: OpCreateDir,
    ) -> BoxedFuture<'a, opendal::Result<RpCreateDir>> {
        self.inner.create_dir_dyn(ctx, path, args)
    }

    fn stat_dyn<'a>(
        &'a self,
        ctx: &'a OperationContext,
        path: &'a str,
        args: OpStat,
    ) -> BoxedFuture<'a, opendal::Result<RpStat>> {
        self.inner.stat_dyn(ctx, path, args)
    }

    fn read_dyn<'a>(
        &'a self,
        _ctx: &'a OperationContext,
        _path: &'a str,
        _args: OpRead,
    ) -> opendal::Result<oio::Reader> {
        Err(
            opendal::Error::new(opendal::ErrorKind::RateLimited, "simulated rate limit")
                .set_temporary(),
        )
    }

    fn write_dyn<'a>(
        &'a self,
        ctx: &'a OperationContext,
        path: &'a str,
        args: OpWrite,
    ) -> opendal::Result<oio::Writer> {
        self.inner.write_dyn(ctx, path, args)
    }

    fn delete_dyn<'a>(&'a self, ctx: &'a OperationContext) -> opendal::Result<oio::Deleter> {
        self.inner.delete_dyn(ctx)
    }

    fn list_dyn<'a>(
        &'a self,
        _ctx: &'a OperationContext,
        _path: &'a str,
        _args: OpList,
    ) -> opendal::Result<oio::Lister> {
        Err(
            opendal::Error::new(opendal::ErrorKind::RateLimited, "simulated rate limit")
                .set_temporary(),
        )
    }

    fn copy_dyn<'a>(
        &'a self,
        ctx: &'a OperationContext,
        from: &'a str,
        to: &'a str,
        args: OpCopy,
    ) -> opendal::Result<oio::Copier> {
        self.inner.copy_dyn(ctx, from, to, args)
    }

    fn compose_dyn<'a>(
        &'a self,
        ctx: &'a OperationContext,
        to: &'a str,
        args: OpCompose,
    ) -> opendal::Result<oio::Composer> {
        self.inner.compose_dyn(ctx, to, args)
    }

    fn rename_dyn<'a>(
        &'a self,
        ctx: &'a OperationContext,
        from: &'a str,
        to: &'a str,
        args: OpRename,
    ) -> BoxedFuture<'a, opendal::Result<RpRename>> {
        self.inner.rename_dyn(ctx, from, to, args)
    }

    fn restore_dyn<'a>(
        &'a self,
        ctx: &'a OperationContext,
        path: &'a str,
        args: OpRestore,
    ) -> BoxedFuture<'a, opendal::Result<RpRestore>> {
        self.inner.restore_dyn(ctx, path, args)
    }

    fn presign_dyn<'a>(
        &'a self,
        ctx: &'a OperationContext,
        path: &'a str,
        args: OpPresign,
    ) -> BoxedFuture<'a, opendal::Result<RpPresign>> {
        self.inner.presign_dyn(ctx, path, args)
    }
}

#[cfg(feature = "memory")]
mod fixture {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use nsh_opendal::opendal::raw::{
        Layer, OpCompose, OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpRestore,
        OpStat, OpWrite, RpCreateDir, RpPresign, RpRename, RpRestore, RpStat, Service, ServiceInfo,
        Servicer, Timestamp, oio,
    };
    use nsh_opendal::opendal::{
        self, Buffer, Capability, Hints, Metadata, OperationContext, Operator, Result,
    };

    const LISTING_ETAG: &str = "\"listing-etag\"";
    const LISTING_MODIFIED_MS: i64 = 1_700_000_000_123;

    #[derive(Debug, Default)]
    struct State {
        stat_calls: usize,
        concurrent: BTreeMap<String, Vec<usize>>,
        write_sizes: BTreeMap<String, Vec<usize>>,
    }

    pub(super) struct Fixture {
        operator: Operator,
        state: Arc<Mutex<State>>,
    }

    impl Fixture {
        pub(super) fn new() -> Self {
            opendal::install_default();
            let state = Arc::new(Mutex::new(State::default()));
            let base =
                Operator::via_iter("memory", std::iter::empty::<(String, String)>()).unwrap();
            let operator = base.layer(FixtureLayer {
                state: state.clone(),
            });
            Self { operator, state }
        }

        pub(super) fn operator(&self) -> Operator {
            self.operator.clone()
        }

        pub(super) fn stat_calls(&self) -> usize {
            self.state.lock().unwrap().stat_calls
        }

        pub(super) fn concurrent_for(&self, path: &str) -> Vec<usize> {
            self.state
                .lock()
                .unwrap()
                .concurrent
                .get(path)
                .cloned()
                .unwrap_or_default()
        }

        pub(super) fn write_sizes_for(&self, path: &str) -> Vec<usize> {
            self.state
                .lock()
                .unwrap()
                .write_sizes
                .get(path)
                .cloned()
                .unwrap_or_default()
        }
    }

    #[derive(Debug)]
    struct FixtureLayer {
        state: Arc<Mutex<State>>,
    }

    impl Layer for FixtureLayer {
        fn apply_service(&self, srv: Servicer) -> Servicer {
            Arc::new(FixtureService {
                inner: srv,
                state: self.state.clone(),
            })
        }
    }

    #[derive(Debug)]
    struct FixtureService {
        inner: Servicer,
        state: Arc<Mutex<State>>,
    }

    impl Service for FixtureService {
        type Reader = oio::Reader;
        type Writer = oio::Writer;
        type Lister = oio::Lister;
        type Deleter = oio::Deleter;
        type Copier = oio::Copier;
        type Composer = oio::Composer;

        fn info(&self) -> ServiceInfo {
            self.inner.info()
        }

        fn capability(&self) -> Capability {
            self.inner.capability()
        }

        fn hints(&self) -> Hints {
            self.inner.hints()
        }

        async fn create_dir(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpCreateDir,
        ) -> Result<RpCreateDir> {
            self.inner.create_dir(ctx, path, args).await
        }

        async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
            self.state.lock().unwrap().stat_calls += 1;
            self.inner.stat(ctx, path, args).await
        }

        fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
            self.inner.read(ctx, path, args)
        }

        fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
            let concurrent = args.concurrent();
            let inner = self.inner.write(ctx, path, args)?;
            self.state
                .lock()
                .unwrap()
                .concurrent
                .entry(path.to_owned())
                .or_default()
                .push(concurrent);
            Ok(Box::new(RecordingWriter {
                inner,
                path: path.to_owned(),
                state: self.state.clone(),
            }))
        }

        fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
            self.inner.delete(ctx)
        }

        fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
            let inner = self.inner.list(ctx, path, args)?;
            Ok(Box::new(FixtureLister { inner }))
        }

        fn copy(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpCopy,
        ) -> Result<Self::Copier> {
            self.inner.copy(ctx, from, to, args)
        }

        fn compose(
            &self,
            ctx: &OperationContext,
            to: &str,
            args: OpCompose,
        ) -> Result<Self::Composer> {
            self.inner.compose(ctx, to, args)
        }

        async fn rename(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpRename,
        ) -> Result<RpRename> {
            self.inner.rename(ctx, from, to, args).await
        }

        async fn restore(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpRestore,
        ) -> Result<RpRestore> {
            self.inner.restore(ctx, path, args).await
        }

        async fn presign(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpPresign,
        ) -> Result<RpPresign> {
            self.inner.presign(ctx, path, args).await
        }
    }

    struct FixtureLister {
        inner: oio::Lister,
    }

    impl oio::List for FixtureLister {
        async fn next(&mut self) -> Result<Option<oio::Entry>> {
            let Some(entry) = self.inner.next().await? else {
                return Ok(None);
            };
            let name = entry.path().rsplit('/').next().unwrap_or(entry.path());
            if name != "a.txt" {
                return Ok(Some(entry));
            }
            let mut builder = entry.metadata().clone().into_builder();
            builder
                .etag(LISTING_ETAG)
                .last_modified(Timestamp::from_millisecond(LISTING_MODIFIED_MS)?);
            Ok(Some(oio::Entry::new(entry.path(), builder.build())))
        }
    }

    struct RecordingWriter {
        inner: oio::Writer,
        path: String,
        state: Arc<Mutex<State>>,
    }

    impl oio::Write for RecordingWriter {
        async fn write(&mut self, bs: Buffer) -> Result<()> {
            let len = bs.len();
            self.inner.write(bs).await?;
            self.state
                .lock()
                .unwrap()
                .write_sizes
                .entry(self.path.clone())
                .or_default()
                .push(len);
            Ok(())
        }

        async fn close(&mut self) -> Result<Metadata> {
            self.inner.close().await
        }

        async fn abort(&mut self) -> Result<()> {
            self.inner.abort().await
        }
    }
}

#[cfg(feature = "memory")]
#[test]
fn js_open_memory_crud_list_and_streaming() {
    let mut app = start_js(
        r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");

        (async () => {
          try {
            const services = OpenDAL.availableServices();
            if (!services.includes("memory")) {
              throw new Error("missing memory service: " + JSON.stringify(services));
            }

            const store = OpenDAL.open("memory");
            if (store.scheme !== "memory") {
              throw new Error("unexpected scheme: " + store.scheme);
            }
            const caps = store.capabilities();
            if (!caps.read || !caps.write || !caps.list || !caps.stat) {
              throw new Error("unexpected caps: " + JSON.stringify(caps));
            }

            await store.writeText("docs/hello.txt", "hello opendal");
            const text = await store.readText("docs/hello.txt");
            if (text !== "hello opendal") {
              throw new Error("unexpected text: " + text);
            }

            const exists = await store.exists("docs/hello.txt");
            if (!exists) throw new Error("expected exists=true");

            const st = await store.stat("docs/hello.txt");
            if (!st.isFile || st.contentLength !== 13) {
              throw new Error("unexpected stat: " + JSON.stringify(st));
            }

            await store.writeText("docs/second.txt", "second");
            const entries = await store.list("docs/");
            const names = entries.map((e) => e.name).sort();
            if (names.join(",") !== "hello.txt,second.txt") {
              throw new Error("unexpected list: " + JSON.stringify(names));
            }

            // `memory` does not support server-side copy -> ENOTSUP.
            if (!caps.copy) {
              let copyCode = null;
              try {
                await store.copy("docs/hello.txt", "docs/copied.txt");
              } catch (err) {
                copyCode = err.code;
              }
              if (copyCode !== "ENOTSUP") {
                throw new Error("expected ENOTSUP for copy, got " + copyCode);
              }
            }

            // Streaming write + read.
            const writer = await store.openWriter("stream/data.txt");
            await writer.writeText("part-1-");
            await writer.writeText("part-2");
            await writer.close();

            const reader = await store.openReader("stream/data.txt");
            const chunks = [];
            for (;;) {
              const chunk = await reader.next();
              if (chunk === null) break;
              chunks.push(new TextDecoder().decode(chunk));
            }
            await reader.close();
            if (chunks.join("") !== "part-1-part-2") {
              throw new Error("unexpected stream: " + chunks.join(""));
            }

            await store.delete("docs/second.txt");
            if (await store.exists("docs/second.txt")) {
              throw new Error("delete did not remove file");
            }

            await store.delete("docs/", { recursive: true });
            if (await store.exists("docs/hello.txt")) {
              throw new Error("recursive delete did not remove directory");
            }

            store.dispose();
            status.set("ok");
          } catch (err) {
            status.set("err:" + (err.code ?? "") + ":" + err.message);
          }
        })();

        mount(() => View({ children: Text({ children: () => status() }) }));
        "#,
    );

    app.wait_for("text:ok").unwrap();
}

#[cfg(feature = "memory")]
#[test]
fn js_error_codes_and_named_operator() {
    opendal::install_default();
    let op = opendal::Operator::via_iter("memory", std::iter::empty::<(String, String)>()).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(op.write("secret.txt", "from-host")).unwrap();

    register_named("host-shared", op);

    let mut app = start_js(
        r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");

        (async () => {
          try {
            const shared = OpenDAL.named("host-shared");
            const val = await shared.readText("secret.txt");
            if (val !== "from-host") throw new Error("unexpected named value: " + val);

            let missingCode = null;
            try {
              await shared.read("does-not-exist.txt");
            } catch (err) {
              missingCode = err.code;
            }
            if (missingCode !== "ENOENT") {
              throw new Error("expected ENOENT, got " + missingCode);
            }

            let missingNamedCode = null;
            try {
              OpenDAL.named("unknown-store");
            } catch (err) {
              missingNamedCode = err.code;
            }
            if (missingNamedCode !== "ENOENT") {
              throw new Error("expected ENOENT for missing named, got " + missingNamedCode);
            }

            let unavailCode = null;
            try {
              OpenDAL.open("nonexistent-backend");
            } catch (err) {
              unavailCode = err.code;
            }
            if (unavailCode !== "ERR_FEATURE_UNAVAILABLE_ON_PLATFORM") {
              throw new Error("expected ERR_FEATURE_UNAVAILABLE_ON_PLATFORM, got " + unavailCode);
            }

            shared.dispose();
            status.set("ok");
          } catch (err) {
            status.set("err:" + (err.code ?? "") + ":" + err.message);
          }
        })();

        mount(() => View({ children: Text({ children: () => status() }) }));
        "#,
    );

    app.wait_for("text:ok").unwrap();
    assert!(unregister_named("host-shared").is_some());
}

#[cfg(feature = "memory")]
#[test]
fn js_error_exposes_codes_kind_and_temporary() {
    opendal::install_default();
    let limited = opendal::Operator::via_iter("memory", std::iter::empty::<(String, String)>())
        .unwrap()
        .layer(RateLimitedLayer);
    register_named("rate-limited", limited);

    let mut app = start_js(
        r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");

        (async () => {
          try {
            const check = (label, actual, expected) => {
              if (actual !== expected) {
                throw new Error(label + ": got " + JSON.stringify(actual) + ", want " + JSON.stringify(expected));
              }
            };

            const store = OpenDAL.open("memory");
            await store.writeText("guarded.txt", "first");
            let conflict = null;
            try {
              await store.writeText("guarded.txt", "second", { ifNotExists: true });
            } catch (err) {
              conflict = err;
            }
            if (conflict === null) throw new Error("expected condition failure");
            check("conflict name", conflict.name, "Error");
            check("conflict code", conflict.code, "ERR_CONDITION_NOT_MATCH");
            check("conflict kind", conflict.kind, "ConditionNotMatch");
            check("conflict temporary", conflict.temporary, false);
            check("conflict syscall", conflict.syscall, "write");
            check("conflict path", conflict.path, "guarded.txt");

            const limited = OpenDAL.named("rate-limited");
            await limited.writeText("slow.txt", "payload");
            let rateLimit = null;
            try {
              await limited.readText("slow.txt");
            } catch (err) {
              rateLimit = err;
            }
            if (rateLimit === null) throw new Error("expected rate limit failure");
            check("rate limit name", rateLimit.name, "Error");
            check("rate limit code", rateLimit.code, "EAGAIN");
            check("rate limit kind", rateLimit.kind, "RateLimited");
            check("rate limit temporary", rateLimit.temporary, true);
            check("rate limit syscall", rateLimit.syscall, "read");
            check("rate limit path", rateLimit.path, "slow.txt");

            let listerError = null;
            try {
              await limited.openLister("logs/");
            } catch (err) {
              listerError = err;
            }
            if (listerError === null) throw new Error("expected lister rate limit failure");
            check("lister code", listerError.code, "EAGAIN");
            check("lister kind", listerError.kind, "RateLimited");
            check("lister temporary", listerError.temporary, true);
            check("lister syscall", listerError.syscall, "openLister");
            check("lister path", listerError.path, "logs/");

            let missing = null;
            try {
              await store.read("missing.txt");
            } catch (err) {
              missing = err;
            }
            if (missing === null) throw new Error("expected not found failure");
            check("missing code", missing.code, "ENOENT");
            check("missing kind", missing.kind, "NotFound");
            check("missing temporary", missing.temporary, false);

            store.dispose();
            limited.dispose();
            status.set("ok");
          } catch (err) {
            status.set("err:" + (err.code ?? "") + ":" + err.message);
          }
        })();

        mount(() => View({ children: Text({ children: () => status() }) }));
        "#,
    );

    app.wait_for("text:ok").unwrap();
    assert!(unregister_named("rate-limited").is_some());
}

#[cfg(all(feature = "r2", feature = "memory"))]
#[test]
fn js_open_r2_accepts_valid_configuration() {
    let mut app = start_js(
        r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");

        (async () => {
          try {
            const store = OpenDAL.open("r2", {
              bucket: "example-bucket",
              account_id: "example-account",
              access_key_id: "example-r2-access-key",
              secret_access_key: "example-r2-secret-key",
            });
            if (store.scheme !== "r2") {
              throw new Error("unexpected scheme: " + store.scheme);
            }
            const signed = await store.presignRead("hello.txt", 60);
            if (!signed.url.includes("example-r2-access-key")) {
              throw new Error("unexpected presigned url: " + signed.url);
            }

            const contentType = "application/pdf";
            const disposition = 'attachment; filename="report.pdf"';
            const cacheControl = "private, max-age=60";
            const signedWithOverrides = await store.presignRead("hello.txt", 60, {
              overrideContentType: contentType,
              overrideContentDisposition: disposition,
              overrideCacheControl: cacheControl,
            });
            // OpenDAL's percent_encode_path mirrors encodeURIComponent but keeps `/`.
            const encoded = (value) => encodeURIComponent(value).replace(/%2F/g, "/");
            for (const [name, value] of [
              ["response-content-type", contentType],
              ["response-content-disposition", disposition],
              ["response-cache-control", cacheControl],
            ]) {
              if (!signedWithOverrides.url.includes(name + "=" + encoded(value))) {
                throw new Error("missing " + name + " in " + signedWithOverrides.url);
              }
            }
            store.dispose();
            status.set("ok");
          } catch (err) {
            status.set("err:" + (err.code ?? "") + ":" + err.message);
          }
        })();

        mount(() => View({ children: Text({ children: () => status() }) }));
        "#,
    );

    app.wait_for("text:ok").unwrap();
}

#[cfg(all(feature = "memory", feature = "azblob"))]
#[test]
fn js_azblob_user_delegation_rejects_disposition_override() {
    let mut app = start_js(
        r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");

        (async () => {
          try {
            const store = OpenDAL.open("azblob", {
              container: "test-container",
              endpoint: "https://exampleaccount.blob.core.windows.net/",
              account_name: "exampleaccount",
              tenant_id: "test-tenant",
              client_id: "test-client",
              client_secret: "test-secret",
            });
            let code = null;
            try {
              await store.presignRead("file.pdf", 60, {
                overrideContentDisposition: 'attachment; filename="file.pdf"',
              });
            } catch (err) {
              code = err.code;
            }
            if (code !== "ENOTSUP") {
              throw new Error("expected ENOTSUP for user delegation override, got " + code);
            }
            store.dispose();
            status.set("ok");
          } catch (err) {
            status.set("err:" + (err.code ?? "") + ":" + err.message);
          }
        })();

        mount(() => View({ children: Text({ children: () => status() }) }));
        "#,
    );

    app.wait_for("text:ok").unwrap();
}

#[cfg(feature = "memory")]
#[test]
fn named_operators_are_isolated_per_engine() {
    let first = NamedOperators::new();
    let second = NamedOperators::new();
    first.register("profile", memory_operator_with("first-engine"));
    second.register("profile", memory_operator_with("second-engine"));

    let code = r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");

        (async () => {
          try {
            const storage = OpenDAL.named("profile");
            const value = await storage.readText("value.txt");
            storage.dispose();
            status.set(value);
          } catch (err) {
            status.set("err:" + (err.code ?? "") + ":" + err.message);
          }
        })();

        mount(() => View({ children: Text({ children: () => status() }) }));
        "#;

    let mut first_app = start_js_with_context(code, EngineContext::default().with(first));
    let mut second_app = start_js_with_context(code, EngineContext::default().with(second));
    first_app.wait_for("text:first-engine").unwrap();
    second_app.wait_for("text:second-engine").unwrap();
}

#[cfg(feature = "memory")]
#[test]
fn engine_scoped_named_operators_do_not_fall_back_to_global() {
    register_named("global-only", memory_operator_with("global"));
    let mut app = start_js_with_context(
        r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");

        try {
          OpenDAL.named("global-only");
          status.set("unexpected");
        } catch (err) {
          status.set(err.code ?? "missing-code");
        }

        mount(() => View({ children: Text({ children: () => status() }) }));
        "#,
        EngineContext::default().with(NamedOperators::new()),
    );

    app.wait_for("text:ENOENT").unwrap();
    assert!(unregister_named("global-only").is_some());
}

#[cfg(feature = "memory")]
#[component]
fn RustStorageDemo() -> impl IntoElement {
    let result = signal(String::from("idle"));
    spawn(async move {
        opendal::install_default();
        let op =
            opendal::Operator::via_iter("memory", std::iter::empty::<(String, String)>()).unwrap();
        op.write("greeting.txt", "hello rust").await.unwrap();
        let buf = op.read("greeting.txt").await.unwrap();
        result.set(String::from_utf8(buf.to_vec()).unwrap());
    });
    view().child(text(move || result.get()))
}

#[cfg(feature = "memory")]
#[test]
fn rust_component_uses_opendal_on_nsh_tokio_runtime() {
    let mut app = Headless::start(EngineConfig::new(Root::of::<RustStorageDemo>())).unwrap();
    app.first_render().unwrap();
    app.wait_for("text:hello rust").unwrap();
}

#[cfg(feature = "memory")]
#[test]
fn js_read_ranges_reader_overlap_and_invalid_text() {
    let mut app = start_js(
        r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");
        const decoder = new TextDecoder();

        (async () => {
          try {
            const store = OpenDAL.open("memory");
            const check = (label, actual, expected) => {
              if (actual !== expected) {
                throw new Error(label + ": got " + JSON.stringify(actual) + ", want " + JSON.stringify(expected));
              }
            };

            await store.writeText("obj", "0123456789");
            await store.writeText("empty", "");

            check("explicit length", decoder.decode(await store.read("obj", { offset: 2, length: 4 })), "2345");
            check("short explicit length", decoder.decode(await store.read("obj", { length: 100 })), "0123456789");
            check("zero length", decoder.decode(await store.read("obj", { length: 0 })), "");
            check("offset at end", decoder.decode(await store.read("obj", { offset: 10, length: 5 })), "");
            check("offset beyond end unbounded", decoder.decode(await store.read("obj", { offset: 20 })), "");
            check("empty object", decoder.decode(await store.read("empty", { length: 5 })), "");
            check("readText range", await store.readText("obj", { offset: 8, length: 5 }), "89");

            await store.write("bin", new Uint8Array([0xff]));
            let utf8Code = null;
            try {
              await store.readText("bin");
            } catch (err) {
              utf8Code = err.code;
            }
            if (utf8Code !== "EILSEQ") {
              throw new Error("expected EILSEQ, got " + utf8Code);
            }

            const reader = await store.openReader("obj", { offset: 2, length: 4 });
            const first = reader.next();
            let overlapName = null;
            try {
              await reader.next();
            } catch (err) {
              overlapName = err.name;
            }
            if (overlapName !== "TypeError") {
              throw new Error("expected TypeError for overlapping next, got " + overlapName);
            }
            check("reader chunk", decoder.decode(await first), "2345");
            if ((await reader.next()) !== null) {
              throw new Error("expected reader EOF at explicit length");
            }
            await reader.close();

            store.dispose();
            status.set("ok");
          } catch (err) {
            status.set("err:" + (err.code ?? "") + ":" + err.message);
          }
        })();

        mount(() => View({ children: Text({ children: () => status() }) }));
        "#,
    );

    app.wait_for("text:ok").unwrap();
}

#[cfg(feature = "memory")]
#[test]
fn js_write_options_expose_metadata_and_reject_invalid_multipart_tuning() {
    let fixture = fixture::Fixture::new();
    register_named("write-options", fixture.operator());
    let mut app = start_js(
        r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");

        (async () => {
          try {
            const store = OpenDAL.named("write-options");
            const check = (label, actual, expected) => {
              if (actual !== expected) {
                throw new Error(label + ": got " + JSON.stringify(actual) + ", want " + JSON.stringify(expected));
              }
            };

            // write(): HTTP metadata, user metadata, and multipart tuning.
            await store.write("raw.bin", new Uint8Array([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]), {
              contentType: "application/octet-stream",
              cacheControl: "max-age=60",
              contentDisposition: 'attachment; filename="raw.bin"',
              contentEncoding: "gzip",
              contentLanguage: "en, fr",
              userMetadata: { owner: "opendal", tag: "write" },
              chunk: 4,
              concurrent: 3,
            });
            const raw = await store.stat("raw.bin");
            check("raw contentType", raw.contentType, "application/octet-stream");
            check("raw cacheControl", raw.cacheControl, "max-age=60");
            check("raw contentDisposition", raw.contentDisposition, 'attachment; filename="raw.bin"');
            check("raw contentEncoding", raw.contentEncoding, "gzip");
            check("raw contentLanguage", raw.contentLanguage, "en, fr");
            check("raw userMetadata owner", raw.userMetadata && raw.userMetadata.owner, "opendal");
            check("raw userMetadata tag", raw.userMetadata && raw.userMetadata.tag, "write");
            check("raw contentMd5 absent", raw.contentMd5, undefined);

            // writeText(): forwards the same options.
            await store.writeText("note.txt", "hello-chunks", {
              contentType: "text/plain",
              cacheControl: "no-cache",
              contentDisposition: "inline",
              contentEncoding: "identity",
              contentLanguage: "zh-CN",
              userMetadata: { owner: "text" },
              chunk: 5,
              concurrent: 2,
            });
            check("note text", await store.readText("note.txt"), "hello-chunks");
            const note = await store.stat("note.txt");
            check("note contentType", note.contentType, "text/plain");
            check("note cacheControl", note.cacheControl, "no-cache");
            check("note contentDisposition", note.contentDisposition, "inline");
            check("note contentEncoding", note.contentEncoding, "identity");
            check("note contentLanguage", note.contentLanguage, "zh-CN");
            check("note userMetadata", note.userMetadata && note.userMetadata.owner, "text");

            // writeText() without options clears the previous optional metadata.
            await store.writeText("note.txt", "plain");
            const plain = await store.stat("note.txt");
            check("plain contentEncoding", plain.contentEncoding, undefined);
            check("plain contentLanguage", plain.contentLanguage, undefined);
            check("plain userMetadata", plain.userMetadata, undefined);

            // Empty user metadata is forwarded and preserved as an empty map.
            await store.writeText("empty-meta.txt", "x", { userMetadata: {} });
            const empty = await store.stat("empty-meta.txt");
            if (empty.userMetadata === null || empty.userMetadata === undefined) {
              throw new Error("expected an empty userMetadata object, got " + JSON.stringify(empty.userMetadata));
            }
            check("empty userMetadata keys", Object.keys(empty.userMetadata).length, 0);

            // openWriter(): forwards metadata, user metadata, and tuning.
            const writer = await store.openWriter("stream.txt", {
              contentType: "text/plain; charset=utf-8",
              cacheControl: "private",
              contentDisposition: "inline",
              contentEncoding: "deflate",
              contentLanguage: "ja",
              userMetadata: { owner: "writer", part: "all" },
              chunk: 8,
              concurrent: 4,
            });
            try {
              await writer.writeText("part-1-");
              await writer.writeText("part-2");
              await writer.close();
            } finally {
              writer.dispose();
            }
            check("stream text", await store.readText("stream.txt"), "part-1-part-2");
            const stream = await store.stat("stream.txt");
            check("stream contentType", stream.contentType, "text/plain; charset=utf-8");
            check("stream cacheControl", stream.cacheControl, "private");
            check("stream contentDisposition", stream.contentDisposition, "inline");
            check("stream contentEncoding", stream.contentEncoding, "deflate");
            check("stream contentLanguage", stream.contentLanguage, "ja");
            check("stream userMetadata owner", stream.userMetadata && stream.userMetadata.owner, "writer");
            check("stream userMetadata part", stream.userMetadata && stream.userMetadata.part, "all");

            // Zero chunk/concurrent rejects with ERR_OUT_OF_RANGE on all write entry points.
            const calls = [
              ["write", (opts) => store.write("reject.bin", new Uint8Array([1]), opts)],
              ["writeText", (opts) => store.writeText("reject.txt", "x", opts)],
              ["openWriter", (opts) => store.openWriter("reject-writer.txt", opts)],
            ];
            for (const [name, call] of calls) {
              for (const [label, opts] of [
                ["chunk 0", { chunk: 0 }],
                ["concurrent 0", { concurrent: 0 }],
              ]) {
                let code = null;
                try {
                  await call(opts);
                } catch (err) {
                  code = err.code;
                }
                check(name + " " + label + " code", code, "ERR_OUT_OF_RANGE");
              }
              for (const [label, opts] of [
                ["fractional chunk", { chunk: 1.5 }],
                ["fractional concurrent", { concurrent: 1.5 }],
                ["overflow chunk", { chunk: 2 ** 64 }],
                ["overflow concurrent", { concurrent: 2 ** 64 }],
                ["negative chunk", { chunk: -1 }],
              ]) {
                let errorName = null;
                try {
                  await call(opts);
                } catch (err) {
                  errorName = err.name;
                }
                check(name + " " + label + " error", errorName, "TypeError");
              }
            }

            store.dispose();
            status.set("ok");
          } catch (err) {
            status.set("err:" + (err.code ?? err.name ?? "") + ":" + err.message);
          }
        })();

        mount(() => View({ children: Text({ children: () => status() }) }));
        "#,
    );

    app.wait_for("text:ok").unwrap();
    assert!(unregister_named("write-options").is_some());

    assert_eq!(fixture.concurrent_for("raw.bin"), vec![3]);
    assert_eq!(fixture.write_sizes_for("raw.bin"), vec![4, 4, 2]);
    assert_eq!(fixture.concurrent_for("note.txt"), vec![2, 1]);
    assert_eq!(&fixture.write_sizes_for("note.txt")[..3], &[5, 5, 2]);
    assert_eq!(fixture.concurrent_for("stream.txt"), vec![4]);
    assert_eq!(fixture.write_sizes_for("stream.txt"), vec![8, 5]);
    for path in ["reject.bin", "reject.txt", "reject-writer.txt"] {
        assert!(fixture.concurrent_for(path).is_empty(), "{path}");
        assert!(fixture.write_sizes_for(path).is_empty(), "{path}");
    }
}

#[cfg(feature = "memory")]
#[test]
fn js_delete_options_batch_and_backend_capability_checks() {
    let mut app = start_js(
        r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");

        (async () => {
          try {
            const store = OpenDAL.open("memory");
            const check = (label, actual, expected) => {
              if (actual !== expected) {
                throw new Error(label + ": got " + JSON.stringify(actual) + ", want " + JSON.stringify(expected));
              }
            };
            const codeOf = async (promise) => {
              try {
                await promise;
                return "ok";
              } catch (err) {
                return err.code ?? err.message;
              }
            };

            // Batch deletion removes all listed objects.
            await store.writeText("batch/a.txt", "a");
            await store.writeText("batch/b.txt", "b");
            await store.writeText("batch/c.txt", "c");
            await store.deleteMany(["batch/a.txt", "batch/b.txt"]);
            check("a deleted", await store.exists("batch/a.txt"), false);
            check("b deleted", await store.exists("batch/b.txt"), false);
            check("c kept", await store.exists("batch/c.txt"), true);

            if (typeof store.removeAll !== "undefined") {
              throw new Error("removeAll should be removed; use delete recursive");
            }

            // Recursive deletion uses delete(path, { recursive: true }).
            await store.createDir("tree/");
            await store.writeText("tree/one.txt", "one");
            await store.writeText("tree/sub/two.txt", "two");
            await store.delete("tree/", { recursive: true });
            check("tree removed", await store.exists("tree/one.txt"), false);
            check("tree child removed", await store.exists("tree/sub/two.txt"), false);

            // Unsupported conditional deletes reject instead of dropping options.
            for (const options of [{ ifMatch: "etag" }, { version: "v1" }]) {
              check(
                "conditional delete " + JSON.stringify(options),
                await codeOf(store.delete("batch/c.txt", options)),
                "ENOTSUP",
              );
            }
            check("c survives rejected deletes", await store.exists("batch/c.txt"), true);

            // Backend capability checks also apply to stat/copy/presign options.
            check(
              "conditional stat",
              await codeOf(store.stat("batch/c.txt", { ifMatch: "etag" })),
              "ENOTSUP",
            );
            check(
              "conditional copy",
              await codeOf(store.copy("batch/c.txt", "copy.txt", { ifNotExists: true })),
              "ENOTSUP",
            );
            check(
              "presign overrides",
              await codeOf(store.presignRead("batch/c.txt", 60, { overrideContentType: "application/pdf" })),
              "ENOTSUP",
            );

            // Plain stat/copy calls without options keep working.
            const st = await store.stat("batch/c.txt");
            check("plain stat file", st.isFile, true);
            check("plain stat length", st.contentLength, 1);

            // A trailing slash scopes recursive deletion; without it, prefix
            // deletion on memory also removes sibling paths with the same prefix.
            await store.writeText("hazard/one.txt", "one");
            await store.writeText("hazard-other/two.txt", "two");
            await store.delete("hazard/", { recursive: true });
            check("hazard slash removed", await store.exists("hazard/one.txt"), false);
            check("hazard slash keeps sibling", await store.exists("hazard-other/two.txt"), true);
            await store.writeText("hazard/one.txt", "one");
            await store.delete("hazard", { recursive: true });
            check("hazard no slash removed", await store.exists("hazard/one.txt"), false);
            check("hazard no slash over-deletes sibling", await store.exists("hazard-other/two.txt"), false);

            // auto-simulate derives directory stat/exists via listing on memory.
            await store.writeText("dirsim/child.txt", "child");
            const dirStat = await store.stat("dirsim/");
            check("simulated dir mode", dirStat.isDir, true);
            check("simulated dir is file", dirStat.isFile, false);
            check("simulated dir exists", await store.exists("dirsim/"), true);
            check("missing dir exists", await store.exists("missing-dir/"), false);

            store.dispose();
            status.set("ok");
          } catch (err) {
            status.set("err:" + (err.code ?? "") + ":" + err.message);
          }
        })();

        mount(() => View({ children: Text({ children: () => status() }) }));
        "#,
    );

    app.wait_for("text:ok").unwrap();
}

#[cfg(feature = "memory")]
#[test]
fn js_open_lister_streams_limits_closes_and_rejects_overlap() {
    let mut app = start_js(
        r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");

        (async () => {
          try {
            const store = OpenDAL.open("memory");
            await store.writeText("items/a.txt", "a");
            await store.writeText("items/b.txt", "b");
            await store.writeText("items/sub/c.txt", "c");

            // Full recursive streaming list.
            const lister = await store.openLister("items/", { recursive: true });
            const paths = [];
            for (;;) {
              const entry = await lister.next();
              if (entry === null) break;
              if (entry.isFile) paths.push(entry.path);
            }
            await lister.close();
            lister.dispose();
            paths.sort();
            if (paths.join(",") !== "items/a.txt,items/b.txt,items/sub/c.txt") {
              throw new Error("unexpected recursive paths: " + JSON.stringify(paths));
            }

            // Explicit limit stops after N entries.
            const limited = await store.openLister("items/", { recursive: true, limit: 2 });
            let count = 0;
            while ((await limited.next()) !== null) {
              count += 1;
            }
            limited.dispose();
            if (count !== 2) {
              throw new Error("expected 2 entries with limit:2, got " + count);
            }

            // limit: 0 rejects with ERR_OUT_OF_RANGE.
            let zeroCode = null;
            try {
              await store.openLister("items/", { limit: 0 });
            } catch (err) {
              zeroCode = err.code;
            }
            if (zeroCode !== "ERR_OUT_OF_RANGE") {
              throw new Error("expected ERR_OUT_OF_RANGE for limit:0, got " + zeroCode);
            }

            // Overlapping next() rejects immediately with TypeError.
            const overlap = await store.openLister("items/");
            const first = overlap.next();
            let overlapName = null;
            try {
              await overlap.next();
            } catch (err) {
              overlapName = err.name;
            }
            if (overlapName !== "TypeError") {
              throw new Error("expected TypeError for overlapping next, got " + overlapName);
            }
            await first;
            await overlap.close();
            if ((await overlap.next()) !== null) {
              throw new Error("expected null after close()");
            }
            overlap.dispose();

            store.dispose();
            status.set("ok");
          } catch (err) {
            status.set("err:" + (err.code ?? "") + ":" + err.message);
          }
        })();

        mount(() => View({ children: Text({ children: () => status() }) }));
        "#,
    );

    app.wait_for("text:ok").unwrap();
}

#[cfg(feature = "memory")]
#[test]
fn js_list_and_open_lister_expose_listing_metadata_without_stat() {
    let fixture = fixture::Fixture::new();
    register_named("listing-metadata", fixture.operator());
    let mut app = start_js(
        r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");

        (async () => {
          try {
            const store = OpenDAL.named("listing-metadata");

            await store.writeText("entries/a.txt", "a");
            await store.writeText("entries/plain.txt", "b");

            const expectedEtag = '"listing-etag"';
            const expectedMs = 1700000000123;
            const checkEntry = (label, entry, expected) => {
              if (!entry.isFile) {
                throw new Error(label + ": expected file: " + JSON.stringify(entry));
              }
              if (expected) {
                if (entry.lastModifiedMs !== expectedMs) {
                  throw new Error(label + ": lastModifiedMs=" + entry.lastModifiedMs);
                }
                if (entry.etag !== expectedEtag) {
                  throw new Error(label + ": etag=" + entry.etag);
                }
              } else {
                if (Object.prototype.hasOwnProperty.call(entry, "lastModifiedMs") || Object.prototype.hasOwnProperty.call(entry, "etag")) {
                  throw new Error(label + ": expected omitted listing metadata: " + JSON.stringify(entry));
                }
                if (entry.lastModifiedMs !== undefined || entry.etag !== undefined) {
                  throw new Error(label + ": unexpected listing metadata: " + JSON.stringify(entry));
                }
              }
            };

            const listed = await store.list("entries/");
            if (listed.length !== 2) {
              throw new Error("expected 2 listed entries, got " + listed.length);
            }
            const listedByName = Object.fromEntries(listed.map((entry) => [entry.name, entry]));
            checkEntry("list a", listedByName["a.txt"], true);
            checkEntry("list plain", listedByName["plain.txt"], false);

            const lister = await store.openLister("entries/");
            const streamedNames = [];
            try {
              for (;;) {
                const entry = await lister.next();
                if (entry === null) break;
                checkEntry("lister " + entry.name, entry, entry.name === "a.txt");
                streamedNames.push(entry.name);
              }
            } finally {
              await lister.close();
              lister.dispose();
            }
            streamedNames.sort();
            if (streamedNames.join(",") !== "a.txt,plain.txt") {
              throw new Error("unexpected streamed names: " + JSON.stringify(streamedNames));
            }

            store.dispose();
            status.set("ok");
          } catch (err) {
            status.set("err:" + (err.code ?? err.name ?? "") + ":" + err.message);
          }
        })();

        mount(() => View({ children: Text({ children: () => status() }) }));
        "#,
    );

    app.wait_for("text:ok").unwrap();
    assert!(unregister_named("listing-metadata").is_some());
    assert_eq!(fixture.stat_calls(), 0);
}

#[cfg(all(feature = "memory", feature = "fs"))]
#[test]
fn js_copy_and_stat_abort_signal_lifecycle() {
    let dir = std::env::temp_dir().join(format!("nsh-opendal-abort-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let root = dir.to_str().unwrap().to_owned();
    let gate_name = format!("abort-gate-{}", std::process::id());
    let state = std::sync::Arc::new(gate::GateState::default());
    gate::insert(gate_name.clone(), state.clone());

    opendal::install_default();
    let op = opendal::Operator::via_iter("fs", [("root".to_owned(), root)])
        .unwrap()
        .layer(gate::GateLayer::new(state));
    let named = NamedOperators::new();
    named.register("gated", op);

    let code = r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";
        import { GateFixture } from "gate-fixture";

        const status = signal("running");
        const check = (label, actual, expected) => {
          if (actual !== expected) {
            throw new Error(label + ": got " + JSON.stringify(actual) + ", want " + JSON.stringify(expected));
          }
        };
        const tick = () => new Promise((resolve) => setTimeout(resolve, 15));
        const codeOf = async (promise) => {
          try {
            await promise;
            return "ok";
          } catch (err) {
            return err.code ?? err.name ?? err.message;
          }
        };
        const watch = (controller) => {
          const s = controller.signal;
          const counts = { add: 0, remove: 0 };
          const add = s.addEventListener.bind(s);
          const remove = s.removeEventListener.bind(s);
          s.addEventListener = function(type, fn, opts) {
            if (type === "abort") counts.add++;
            return add(type, fn, opts);
          };
          s.removeEventListener = function(type, fn, opts) {
            if (type === "abort") counts.remove++;
            return remove(type, fn, opts);
          };
          return counts;
        };
        (async () => {
          try {
            const store = OpenDAL.named("gated");
            const gate = GateFixture.handle("__GATE__");
            const caps = store.capabilities();
            if (!caps.copy || !caps.stat) {
              throw new Error("unexpected caps: " + JSON.stringify(caps));
            }
            await store.writeText("source.txt", "payload");

            // Normal completion detaches listeners and allows signal reuse.
            {
              const c = new AbortController();
              const counts = watch(c);
              const st = await store.stat("source.txt", { signal: c.signal });
              check("normal stat length", st.contentLength, 7);
              await tick();
              check("normal stat add", counts.add, 1);
              check("normal stat remove", counts.remove, 1);

              await store.copy("source.txt", "normal-copy.txt", { signal: c.signal });
              await tick();
              check("normal copy add", counts.add, 2);
              check("normal copy remove", counts.remove, 2);
              check("normal copy content", await store.readText("normal-copy.txt"), "payload");
            }

            // Error completion detaches listeners and allows reuse.
            {
              const c = new AbortController();
              const counts = watch(c);
              check("missing stat", await codeOf(store.stat("missing.txt", { signal: c.signal })), "ENOENT");
              await tick();
              check("error stat add", counts.add, 1);
              check("error stat remove", counts.remove, 1);
              check("missing copy", await codeOf(store.copy("missing.txt", "no-copy.txt", { signal: c.signal })), "ENOENT");
              await tick();
              check("error copy add", counts.add, 2);
              check("error copy remove", counts.remove, 2);
              const st = await store.stat("source.txt", { signal: c.signal });
              check("reuse after error length", st.contentLength, 7);
              await tick();
              check("reuse after error add", counts.add, 3);
              check("reuse after error remove", counts.remove, 3);
            }

            // Pre-aborted signal rejects before adding listeners or starting work.
            {
              const before = gate.started();
              const c = new AbortController();
              c.abort();
              const counts = watch(c);
              check("preabort stat", await codeOf(store.stat("source.txt", { signal: c.signal })), "ABORT_ERR");
              check("preabort copy", await codeOf(store.copy("source.txt", "preabort.txt", { signal: c.signal })), "ABORT_ERR");
              await tick();
              check("preabort add", counts.add, 0);
              check("preabort remove", counts.remove, 0);
              check("preabort started", gate.started(), before);
              check("preabort no copy", await store.exists("preabort.txt"), false);
            }

            // In-flight stat abort drops pending work and rejects with ABORT_ERR.
            {
              const c = new AbortController();
              const counts = watch(c);
              gate.block();
              const before = gate.started();
              const droppedBefore = gate.dropped();
              const finishedBefore = gate.finished();
              const p = store.stat("source.txt", { signal: c.signal });
              await gate.waitStarted(before + 1);
              c.abort();
              let code = null;
              let name = null;
              try {
                await p;
              } catch (err) {
                code = err.code;
                name = err.name;
              }
              await tick();
              check("inflight stat code", code, "ABORT_ERR");
              check("inflight stat name", name, "AbortError");
              check("inflight stat add", counts.add, 1);
              check("inflight stat remove", counts.remove, 1);
              check("inflight stat dropped", gate.dropped(), droppedBefore + 1);
              check("inflight stat finished", gate.finished(), finishedBefore);
              const startedAfter = gate.started();
              check("postabort stat", await codeOf(store.stat("source.txt", { signal: c.signal })), "ABORT_ERR");
              await tick();
              check("postabort stat add", counts.add, 1);
              check("postabort stat remove", counts.remove, 1);
              check("postabort stat started", gate.started(), startedAfter);
            }

            // In-flight copy abort drops pending work before destination creation.
            {
              const c = new AbortController();
              const counts = watch(c);
              const before = gate.started();
              const droppedBefore = gate.dropped();
              const finishedBefore = gate.finished();
              const p = store.copy("source.txt", "aborted-copy.txt", { signal: c.signal });
              await gate.waitStarted(before + 1);
              c.abort();
              check("inflight copy code", await codeOf(p), "ABORT_ERR");
              await tick();
              check("inflight copy add", counts.add, 1);
              check("inflight copy remove", counts.remove, 1);
              check("inflight copy dropped", gate.dropped(), droppedBefore + 1);
              check("inflight copy finished", gate.finished(), finishedBefore);
              gate.unblock();
              check("inflight copy not created", await store.exists("aborted-copy.txt"), false);
            }

            // Abort wins when blocked work is released in the same turn before repoll.
            {
              const c = new AbortController();
              const counts = watch(c);
              gate.block();
              const before = gate.started();
              const droppedBefore = gate.dropped();
              const finishedBefore = gate.finished();
              const progressedBefore = gate.progressed();
              const p = store.copy("source.txt", "race-copy.txt", { signal: c.signal });
              await gate.waitStarted(before + 1);
              c.abort();
              gate.unblock();
              check("race copy code", await codeOf(p), "ABORT_ERR");
              await tick();
              check("race copy add", counts.add, 1);
              check("race copy remove", counts.remove, 1);
              check("race copy dropped", gate.dropped(), droppedBefore + 1);
              check("race copy finished", gate.finished(), finishedBefore);
              check("race copy progressed", gate.progressed(), progressedBefore);
              check("race copy not created", await store.exists("race-copy.txt"), false);
            }

            // A shared signal aborts and detaches two concurrent operations.
            {
              const c = new AbortController();
              const counts = watch(c);
              gate.block();
              const before = gate.started();
              const droppedBefore = gate.dropped();
              const finishedBefore = gate.finished();
              const p1 = store.stat("source.txt", { signal: c.signal });
              const p2 = store.copy("source.txt", "shared-abort.txt", { signal: c.signal });
              await gate.waitStarted(before + 2);
              c.abort();
              const [c1, c2] = await Promise.all([codeOf(p1), codeOf(p2)]);
              await tick();
              check("shared stat code", c1, "ABORT_ERR");
              check("shared copy code", c2, "ABORT_ERR");
              check("shared add", counts.add, 2);
              check("shared remove", counts.remove, 2);
              check("shared dropped", gate.dropped(), droppedBefore + 2);
              check("shared finished", gate.finished(), finishedBefore);
              gate.unblock();
              check("shared copy not created", await store.exists("shared-abort.txt"), false);
            }

            // Setup failures reject before listener subscription or work start.
            {
              const failures = [
                {
                  label: "remove non-function",
                  expected: "not a function",
                  setup: (s) => { s.removeEventListener = 42; },
                },
                {
                  label: "bind non-function",
                  expected: "a function",
                  setup: (s) => { s.removeEventListener = { bind() { return 42; } }; },
                },
                {
                  label: "bind throws",
                  expected: "bind boom",
                  setup: (s) => { s.removeEventListener = { bind() { throw new Error("bind boom"); } }; },
                },
              ];
              for (const failure of failures) {
                for (const [kind, call] of [
                  ["stat", (signal) => store.stat("source.txt", { signal })],
                  ["copy", (signal) => store.copy("source.txt", "setup-fail.txt", { signal })],
                ]) {
                  const c = new AbortController();
                  const counts = watch(c);
                  failure.setup(c.signal);
                  const startedBefore = gate.started();
                  const droppedBefore = gate.dropped();
                  let text = "";
                  try {
                    await call(c.signal);
                    text = "resolved";
                  } catch (err) {
                    text = (err.name ?? "err") + ":" + (err.message ?? String(err));
                  }
                  await tick();
                  if (text === "resolved" || !text.includes(failure.expected)) {
                    throw new Error(failure.label + "/" + kind + " unexpected error: " + text);
                  }
                  check(failure.label + "/" + kind + " add", counts.add, 0);
                  check(failure.label + "/" + kind + " remove", counts.remove, 0);
                  check(failure.label + "/" + kind + " started", gate.started(), startedBefore);
                  check(failure.label + "/" + kind + " dropped", gate.dropped(), droppedBefore);
                  check(failure.label + "/" + kind + " no copy", await store.exists("setup-fail.txt"), false);
                }
              }
            }

            // A throwing addEventListener that registered still detaches via the prepared callback.
            {
              const c = new AbortController();
              const counts = watch(c);
              const nativeAdd = c.signal.addEventListener;
              c.signal.addEventListener = function(type, fn, opts) {
                nativeAdd.call(this, type, fn, opts);
                throw new Error("add boom");
              };
              const startedBefore = gate.started();
              const droppedBefore = gate.dropped();
              let text = "";
              try {
                await store.stat("source.txt", { signal: c.signal });
                text = "resolved";
              } catch (err) {
                text = (err.name ?? "err") + ":" + (err.message ?? String(err));
              }
              await tick();
              if (text === "resolved" || !text.includes("add boom")) {
                throw new Error("add throw unexpected error: " + text);
              }
              check("add throw add", counts.add, 1);
              check("add throw remove", counts.remove, 1);
              check("add throw started", gate.started(), startedBefore);
              check("add throw dropped", gate.dropped(), droppedBefore);
              c.abort();
              await tick();
              check("add throw after abort started", gate.started(), startedBefore);
            }

            store.dispose();
            status.set("ok");
          } catch (err) {
            status.set("err:" + (err.code ?? "") + ":" + err.message + " @ " + (err.stack ?? "no-stack"));
          }
        })();

        mount(() => View({ children: Text({ children: () => status() }) }));
        "#
    .replace("__GATE__", &gate_name);

    let mut ui_set = nsh_core::element::Registry::ui_set("gate-fixture");
    ui_set
        .module::<gate::GateFixture>()
        .class::<gate::GateHandle>();
    let mut config = EngineConfig::new(Bundle::source(code));
    config.ui_sets.push(nsh_opendal::registry());
    config.ui_sets.push(ui_set);
    config.context = EngineContext::default().with(named);
    let mut app = Headless::start(config).unwrap();
    app.first_render().unwrap();
    app.wait_for("text:ok").unwrap();

    gate::remove(&gate_name);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "fs")]
#[test]
fn js_open_fs_roundtrip() {
    let dir = std::env::temp_dir().join(format!("nsh-opendal-fs-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let root = dir
        .to_str()
        .unwrap()
        .replace('\\', "\\\\")
        .replace('"', "\\\"");

    let bundle = Bundle::source(format!(
        r#"
        import {{ mount, signal, Text, View }} from "nsh";
        import {{ OpenDAL }} from "nsh-opendal";

        const status = signal("running");

        (async () => {{
          try {{
            const store = OpenDAL.open("fs", {{ root: "{root}" }});
            await store.writeText("hello.txt", "from-fs");
            const text = await store.readText("hello.txt");
            if (text !== "from-fs") throw new Error("unexpected text: " + text);
            await store.copy("hello.txt", "copy.txt");
            if ((await store.readText("copy.txt")) !== "from-fs") {{
              throw new Error("unexpected copy");
            }}

            // fs supports stat/copy but not conditional options; reject, do not ignore.
            let statCode = null;
            try {{
              await store.stat("hello.txt", {{ ifMatch: "etag" }});
            }} catch (err) {{
              statCode = err.code;
            }}
            if (statCode !== "ENOTSUP") {{
              throw new Error("expected ENOTSUP for conditional stat, got " + statCode);
            }}
            let copyCode = null;
            try {{
              await store.copy("hello.txt", "conditional.txt", {{ ifNotExists: true }});
            }} catch (err) {{
              copyCode = err.code;
            }}
            if (copyCode !== "ENOTSUP") {{
              throw new Error("expected ENOTSUP for conditional copy, got " + copyCode);
            }}
            if (await store.exists("conditional.txt")) {{
              throw new Error("conditional copy should not create destination");
            }}

            await store.writeText("partial.txt", "p");
            await store.createDir("nonempty/");
            await store.writeText("nonempty/child.txt", "child");
            let manyCode = null;
            try {{
              await store.deleteMany(["partial.txt", "nonempty/"]);
            }} catch (err) {{
              manyCode = err.code;
            }}
            if (manyCode !== "EIO") {{
              throw new Error("expected EIO for partial deleteMany, got " + manyCode);
            }}
            if (await store.exists("partial.txt")) {{
              throw new Error("deleteMany should delete earlier path before failure");
            }}
            if (!(await store.exists("nonempty/child.txt"))) {{
              throw new Error("deleteMany failed path must remain");
            }}
            await store.delete("nonempty/", {{ recursive: true }});

            await store.delete("hello.txt");
            await store.delete("copy.txt");
            store.dispose();
            status.set("ok");
          }} catch (err) {{
            status.set("err:" + (err.code ?? "") + ":" + err.message);
          }}
        }})();

        mount(() => View({{ children: Text({{ children: () => status() }}) }}));
        "#
    ));
    let mut config = EngineConfig::new(bundle);
    config.ui_sets.push(nsh_opendal::registry());
    let mut app = Headless::start(config).unwrap();
    app.first_render().unwrap();
    app.wait_for("text:ok").unwrap();

    let _ = std::fs::remove_dir_all(&dir);
}
