import { mount, signal, Text, View } from "nsh";
import { OpenDAL } from "nsh-opendal";

const services = OpenDAL.availableServices().join(",");

function App() {
  const status = signal("running");

  void (async () => {
    try {
      const mem = OpenDAL.open("memory");
      await mem.writeText("hello.txt", "from-app");
      const text = await mem.readText("hello.txt");
      if (text !== "from-app") {
        throw new Error(`unexpected memory read: ${text}`);
      }

      const writer = await mem.openWriter("stream.txt", { concurrent: 2 });
      await writer.writeText("chunk-1:");
      await writer.writeText("chunk-2");
      await writer.close();

      const reader = await mem.openReader("stream.txt");
      const chunks: Uint8Array[] = [];
      for (let chunk = await reader.next(); chunk !== null; chunk = await reader.next()) {
        chunks.push(chunk);
      }
      await reader.close();
      const total = chunks.reduce((sum, c) => sum + c.byteLength, 0);
      const merged = new Uint8Array(total);
      let offset = 0;
      for (const c of chunks) {
        merged.set(c, offset);
        offset += c.byteLength;
      }
      const streamText = new TextDecoder().decode(merged);
      if (streamText !== "chunk-1:chunk-2") {
        throw new Error(`unexpected stream read: ${streamText}`);
      }

      const abandoned = await mem.openWriter("abandoned.txt");
      abandoned.dispose();
      mem.dispose();

      const s3 = OpenDAL.open("s3", {
        bucket: "example-bucket",
        region: "us-east-1",
        endpoint: "https://s3.us-east-1.amazonaws.com",
        access_key_id: "example-ak",
        secret_access_key: "example-sk",
      });
      const signed = await s3.presignRead("hello.txt", 60);
      s3.dispose();
      if (!signed.url.includes("example-bucket")) {
        throw new Error(`unexpected s3 presign url: ${signed.url}`);
      }

      const r2 = OpenDAL.open("r2", {
        bucket: "example-bucket",
        account_id: "example-account",
        access_key_id: "example-r2-ak",
        secret_access_key: "example-r2-sk",
      });
      const r2Signed = await r2.presignRead("hello.txt", 60);
      r2.dispose();
      if (!r2Signed.url.includes("example-r2-ak")) {
        throw new Error(`unexpected r2 presign url: ${r2Signed.url}`);
      }

      const oss = OpenDAL.open("oss", {
        bucket: "example-bucket",
        endpoint: "https://oss-cn-hangzhou.aliyuncs.com",
        access_key_id: "example-oss-ak",
        access_key_secret: "example-oss-sk",
      });
      const ossSigned = await oss.presignRead("hello.txt", 60);
      oss.dispose();
      if (!ossSigned.url.includes("example-bucket")) {
        throw new Error(`unexpected oss presign url: ${ossSigned.url}`);
      }

      const loc = (globalThis as { location?: { origin?: string } }).location;
      if (loc?.origin && loc.origin.startsWith("http")) {
        const http = OpenDAL.open("http", { endpoint: loc.origin });
        const page = await http.readText("index.html");
        http.dispose();
        if (!page.toLowerCase().includes("<html") && !page.toLowerCase().includes("<!doctype")) {
          throw new Error(`unexpected http response: ${page.slice(0, 80)}`);
        }
        status.set("ok:web");
      } else {
        status.set("ok:native");
      }
    } catch (err) {
      status.set(`error:${String(err)}`);
    }
  })();

  return (
    <View>
      <Text>{services}</Text>
      <Text>{status()}</Text>
    </View>
  );
}

mount(() => <App />);
