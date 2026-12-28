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

            await store.removeAll("docs/");
            if (await store.exists("docs/hello.txt")) {
              throw new Error("removeAll did not remove directory");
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
            await store.delete("hello.txt");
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
