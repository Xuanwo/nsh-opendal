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
            // Host-registered named operator works without passing config from JS.
            const shared = OpenDAL.named("host-shared");
            const val = await shared.readText("secret.txt");
            if (val !== "from-host") throw new Error("unexpected named value: " + val);

            // Missing object rejects with ENOENT.
            let missingCode = null;
            try {
              await shared.read("does-not-exist.txt");
            } catch (err) {
              missingCode = err.code;
            }
            if (missingCode !== "ENOENT") {
              throw new Error("expected ENOENT, got " + missingCode);
            }

            // Missing named operator throws ENOENT.
            let missingNamedCode = null;
            try {
              OpenDAL.named("unknown-store");
            } catch (err) {
              missingNamedCode = err.code;
            }
            if (missingNamedCode !== "ENOENT") {
              throw new Error("expected ENOENT for missing named, got " + missingNamedCode);
            }

            // Uncompiled scheme throws ERR_FEATURE_UNAVAILABLE_ON_PLATFORM.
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
fn js_reader_preserves_snapshot_across_overwrite() {
    let mut app = start_js(
        r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");
        const decoder = new TextDecoder();

        (async () => {
          try {
            const store = OpenDAL.open("memory");
            const a = "A".repeat(2 * 1024 * 1024);
            const b = "B".repeat(2 * 1024 * 1024);
            await store.writeText("snapshot.txt", a);
            const reader = await store.openReader("snapshot.txt");
            const first = await reader.next();
            if (first === null) throw new Error("expected first chunk");
            if (first.length === 0 || first.length >= a.length) {
              throw new Error("expected bounded first chunk, got " + first.length + " of " + a.length);
            }
            const chunks = [decoder.decode(first)];
            await store.writeText("snapshot.txt", b);
            let later = 0;
            for (;;) {
              const chunk = await reader.next();
              if (chunk === null) break;
              if (chunk.length > 0) later += 1;
              chunks.push(decoder.decode(chunk));
            }
            if (later === 0) {
              throw new Error("expected a nonempty chunk after overwrite");
            }
            const actual = chunks.join("");
            if (actual.length !== a.length) {
              throw new Error("snapshot length " + actual.length + " != " + a.length);
            }
            if (actual !== a) {
              throw new Error("snapshot read mixed object versions");
            }
            reader.dispose();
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
mod fs_service {
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(label: &str) -> Self {
            loop {
                let path = std::env::temp_dir().join(format!(
                    "nsh-opendal-fs-{}-{}-{label}",
                    std::process::id(),
                    NEXT_TEMP.fetch_add(1, Ordering::Relaxed)
                ));
                match std::fs::create_dir(&path) {
                    Ok(()) => return Self(path),
                    Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                    Err(err) => panic!("create temp dir {}: {err}", path.display()),
                }
            }
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn js_string(value: &str) -> String {
        let mut out = String::from("\"");
        for ch in value.chars() {
            match ch {
                '\\' => out.push_str("\\\\"),
                '"' => out.push_str("\\\""),
                _ => out.push(ch),
            }
        }
        out.push('"');
        out
    }

    fn start_js_with_access(code: &str, data_dir: &Path, capabilities: &str) -> Headless {
        let bundle = Bundle::source(code.to_owned())
            .with_capabilities_json(Some(capabilities))
            .unwrap();
        let mut config = EngineConfig::new(bundle);
        config.ui_sets.push(nsh_opendal::registry());
        config.data_dir = Some(data_dir.to_path_buf());
        let mut app = Headless::start(config).unwrap();
        app.first_render().unwrap();
        app
    }

    fn app_data(temp: &TempDir) -> PathBuf {
        let data = temp.path().join("appdata");
        std::fs::create_dir(&data).unwrap();
        data
    }

    #[test]
    fn js_fs_rejects_atomic_write_dir_without_creating_it() {
        let temp = TempDir::new("atomic");
        let root = temp.path().join("root");
        let atomic = temp.path().join("outside-atomic");
        std::fs::create_dir_all(&root).unwrap();

        let root_json = js_string(root.to_str().unwrap());
        let atomic_json = js_string(atomic.to_str().unwrap());
        let capabilities = format!(r#"{{"fs":{{"read":[{root_json}],"write":[{root_json}]}}}}"#);
        let script = r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");
        const results = [];
        for (const config of [
          { root: __ROOT__, atomic_write_dir: __ATOMIC__ },
          { root: __ROOT__, Atomic_Write_Dir: __ATOMIC__ },
        ]) {
          try {
            const store = OpenDAL.open("fs", config);
            store.dispose();
            results.push("opened");
          } catch (err) {
            results.push((err.code ?? "") + ":" + (err.permission ?? ""));
          }
        }
        status.set(results.join(","));
        mount(() => View({ children: Text({ children: () => status() }) }));
        "#
        .replace("__ROOT__", &root_json)
        .replace("__ATOMIC__", &atomic_json);

        let mut app = start_js_with_access(&script, &app_data(&temp), &capabilities);
        app.wait_for("text:ERR_ACCESS_DENIED:fs,ERR_ACCESS_DENIED:fs")
            .unwrap();
        assert!(root.is_dir());
        assert!(!atomic.exists(), "atomic_write_dir must not be created");
    }

    #[test]
    fn js_fs_read_only_grant_allows_reads_and_denies_every_mutation() {
        let temp = TempDir::new("readonly");
        let root = temp.path().join("root");
        let nested = root.join("sub");
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(root.join("hello.txt"), "read only data").unwrap();
        std::fs::write(nested.join("nested.txt"), "nested").unwrap();

        let root_json = js_string(root.to_str().unwrap());
        let capabilities = format!(r#"{{"fs":{{"read":[{root_json}]}}}}"#);
        let script = r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");

        (async () => {
          try {
            const store = OpenDAL.open("fs", { root: __ROOT__ });
            if (store.scheme !== "fs") {
              throw new Error("unexpected scheme: " + store.scheme);
            }
            const caps = store.capabilities();
            if (
              caps.write !== false ||
              caps.writeCanMulti !== false ||
              caps.delete !== false ||
              caps.createDir !== false ||
              caps.copy !== false ||
              caps.rename !== false ||
              caps.presignWrite !== false
            ) {
              throw new Error("read-only grants must advertise no mutations: " + JSON.stringify(caps));
            }
            if (caps.read !== true || caps.stat !== true || caps.list !== true) {
              throw new Error("read-only grants must keep reads: " + JSON.stringify(caps));
            }

            const text = await store.readText("hello.txt");
            if (text !== "read only data") {
              throw new Error("unexpected text: " + text);
            }
            const st = await store.stat("hello.txt");
            if (!st.isFile || st.contentLength !== 14) {
              throw new Error("unexpected stat: " + JSON.stringify(st));
            }
            if (!(await store.exists("hello.txt"))) {
              throw new Error("expected hello.txt to exist");
            }
            const entries = await store.list("sub/");
            if (!entries.some((e) => e.name === "nested.txt" && e.isFile)) {
              throw new Error("unexpected list: " + JSON.stringify(entries));
            }
            const reader = await store.openReader("hello.txt");
            const chunks = [];
            for (;;) {
              const chunk = await reader.next();
              if (chunk === null) break;
              chunks.push(new TextDecoder().decode(chunk));
            }
            await reader.close();
            if (chunks.join("") !== "read only data") {
              throw new Error("unexpected stream: " + chunks.join(""));
            }

            const attempts = [
              ["write", () => store.write("blocked.bin", new Uint8Array([1, 2, 3]))],
              ["writeText", () => store.writeText("blocked.txt", "blocked")],
              ["openWriter", () => store.openWriter("stream.txt")],
              ["delete", () => store.delete("hello.txt")],
              ["removeAll", () => store.removeAll("sub/")],
              ["createDir", () => store.createDir("created")],
              ["copy", () => store.copy("hello.txt", "copy.txt")],
              ["rename", () => store.rename("hello.txt", "moved.txt")],
              ["presignWrite", () => store.presignWrite("new.txt", 60)],
            ];
            const wrong = [];
            for (const [name, attempt] of attempts) {
              try {
                await attempt();
                wrong.push(name + ":resolved");
              } catch (err) {
                if (err.code !== "ERR_ACCESS_DENIED" || err.permission !== "fs") {
                  wrong.push(name + ":" + (err.code ?? "") + ":" + (err.permission ?? ""));
                }
              }
            }
            if (wrong.length) {
              throw new Error(wrong.join(","));
            }

            store.dispose();
            status.set("ok");
          } catch (err) {
            status.set("err:" + (err.code ?? "") + ":" + err.message);
          }
        })();

        mount(() => View({ children: Text({ children: () => status() }) }));
        "#
        .replace("__ROOT__", &root_json);

        let mut app = start_js_with_access(&script, &app_data(&temp), &capabilities);
        app.wait_for("text:ok").unwrap();

        assert_eq!(
            std::fs::read_to_string(root.join("hello.txt")).unwrap(),
            "read only data"
        );
        assert_eq!(
            std::fs::read_to_string(nested.join("nested.txt")).unwrap(),
            "nested"
        );
        let mut entries: Vec<String> = std::fs::read_dir(&root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        entries.sort();
        assert_eq!(entries, ["hello.txt", "sub"]);
    }

    #[test]
    fn js_fs_read_only_missing_root_is_not_created() {
        let temp = TempDir::new("missing");
        let missing = temp.path().join("missing");
        let root_json = js_string(missing.to_str().unwrap());
        let capabilities = format!(r#"{{"fs":{{"read":[{root_json}]}}}}"#);
        let script = r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");
        try {
          OpenDAL.open("fs", { root: __ROOT__ });
          status.set("opened");
        } catch (err) {
          status.set("err:" + (err.code ?? ""));
        }
        mount(() => View({ children: Text({ children: () => status() }) }));
        "#
        .replace("__ROOT__", &root_json);

        let mut app = start_js_with_access(&script, &app_data(&temp), &capabilities);
        app.wait_for("text:err:ENOENT").unwrap();
        assert!(!missing.exists(), "read-only root must not be created");
    }

    #[test]
    fn js_fs_read_write_grant_writes_and_creates_missing_root() {
        let temp = TempDir::new("readwrite");
        let root = temp.path().join("root");
        let root_json = js_string(root.to_str().unwrap());
        let capabilities = format!(r#"{{"fs":{{"read":[{root_json}],"write":[{root_json}]}}}}"#);
        let script = r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");

        (async () => {
          try {
            const store = OpenDAL.open("fs", { root: __ROOT__ });
            const caps = store.capabilities();
            if (
              caps.write !== true ||
              caps.writeCanMulti !== true ||
              caps.delete !== true ||
              caps.createDir !== true ||
              caps.copy !== true ||
              caps.rename !== true
            ) {
              throw new Error("read-write grants must advertise mutations: " + JSON.stringify(caps));
            }
            await store.writeText("created.txt", "created");
            if ((await store.readText("created.txt")) !== "created") {
              throw new Error("write/read roundtrip failed");
            }
            await store.copy("created.txt", "copy.txt");
            await store.rename("copy.txt", "moved.txt");
            if (!(await store.exists("moved.txt"))) {
              throw new Error("move failed");
            }
            await store.delete("moved.txt");
            await store.createDir("dir");
            await store.removeAll("dir/");
            store.dispose();
            status.set("ok");
          } catch (err) {
            status.set("err:" + (err.code ?? "") + ":" + err.message);
          }
        })();

        mount(() => View({ children: Text({ children: () => status() }) }));
        "#
        .replace("__ROOT__", &root_json);

        let mut app = start_js_with_access(&script, &app_data(&temp), &capabilities);
        app.wait_for("text:ok").unwrap();
        assert!(root.is_dir());
        assert_eq!(
            std::fs::read_to_string(root.join("created.txt")).unwrap(),
            "created"
        );
    }

    #[test]
    fn js_fs_read_only_file_root_is_rejected_with_enotdir() {
        let temp = TempDir::new("enotdir");
        let root = temp.path().join("root-file");
        std::fs::write(&root, "not a directory").unwrap();
        let root_json = js_string(root.to_str().unwrap());
        let capabilities = format!(r#"{{"fs":{{"read":[{root_json}]}}}}"#);
        let script = r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");
        try {
          OpenDAL.open("fs", { root: __ROOT__ });
          status.set("opened");
        } catch (err) {
          status.set("err:" + (err.code ?? ""));
        }
        mount(() => View({ children: Text({ children: () => status() }) }));
        "#
        .replace("__ROOT__", &root_json);

        let mut app = start_js_with_access(&script, &app_data(&temp), &capabilities);
        app.wait_for("text:err:ENOTDIR").unwrap();
        assert_eq!(std::fs::read_to_string(&root).unwrap(), "not a directory");
    }

    // Apple filesystems reject non-UTF-8 filenames with EILSEQ, so this fixture
    // needs a Unix filesystem that can create them.
    #[cfg(all(unix, not(target_vendor = "apple")))]
    #[test]
    fn js_fs_rejects_non_utf8_host_root_without_creating_lossy_directory() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let temp = TempDir::new("non-utf8");
        let host_dir = temp.path().join(OsString::from_vec(b"host-\xff".to_vec()));
        std::fs::create_dir(&host_dir).unwrap();
        let lossy = PathBuf::from(host_dir.to_string_lossy().into_owned());
        assert_ne!(lossy, host_dir);
        assert!(!lossy.exists());

        let script = r#"
        import { mount, signal, Text, View } from "nsh";
        import { OpenDAL } from "nsh-opendal";

        const status = signal("running");
        try {
          OpenDAL.open("fs", { root: "${dataDir}" });
          status.set("opened");
        } catch (err) {
          status.set("err:" + (err.code ?? ""));
        }
        mount(() => View({ children: Text({ children: () => status() }) }));
        "#;

        for capabilities in [
            r#"{"fs":{"read":["${dataDir}"]}}"#,
            r#"{"fs":{"read":["${dataDir}"],"write":["${dataDir}"]}}"#,
        ] {
            let mut app = start_js_with_access(script, &host_dir, capabilities);
            app.wait_for("text:err:EINVAL").unwrap();
            assert!(
                !lossy.exists(),
                "OpenDAL must not create a lossy root directory"
            );
            let entries: Vec<_> = std::fs::read_dir(temp.path())
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect();
            assert_eq!(
                entries.len(),
                1,
                "unexpected directory created: {entries:?}"
            );
        }
    }
}
