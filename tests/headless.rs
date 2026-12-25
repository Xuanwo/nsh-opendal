//! End-to-end headless NSH integration tests covering both JS/QuickJS module
//! consumption (`import { OpenDAL } from "nsh-opendal"`) and Rust components.

#![cfg(feature = "memory")]

use nsh_core::{
    element::{EngineContext, Root},
    prelude::*,
};
use nsh_engine::{Bundle, EngineConfig};
use nsh_opendal::{NamedOperators, opendal, register_named, unregister_named};
use nsh_testing::Headless;

fn start_js(code: &str) -> Headless {
    start_js_with_context(code, EngineContext::default())
}

fn start_js_with_context(code: &str, context: EngineContext) -> Headless {
    let bundle = Bundle::source(code.to_owned());
    let mut config = EngineConfig::new(bundle);
    config.ui_sets.push(nsh_opendal::registry());
    config.context = context;
    let mut app = Headless::start(config).unwrap();
    app.first_render().unwrap();
    app
}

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

#[test]
fn rust_component_uses_opendal_on_nsh_tokio_runtime() {
    let mut app = Headless::start(EngineConfig::new(Root::of::<RustStorageDemo>())).unwrap();
    app.first_render().unwrap();
    app.wait_for("text:hello rust").unwrap();
}
