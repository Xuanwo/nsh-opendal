import process from "process";
import { expect, open, test } from "nsh/test";
import { OpenDAL } from "nsh-opendal";

test("nsh-opendal consumer E2E (memory, s3, r2, oss, http)", async () => {
  const services = OpenDAL.availableServices();
  expect(services).toContain("memory");
  expect(services).toContain("s3");
  expect(services).toContain("r2");
  expect(services).toContain("oss");
  expect(services).toContain("http");

  const app = await open("./App.tsx");
  await app.waitFor("text:/^(ok:|error:)/", { timeout: 15_000 });
  const texts = app.texts();
  expect(texts.join(" ")).toContain("memory");
  const status = texts.find((t) => t.startsWith("ok:") || t.startsWith("error:"));
  if (process.env.NSH_EXPECT_WEB === "1") {
    expect(status).toBe("ok:web");
  } else {
    expect(status).toMatch(/^ok:(native|web)$/);
  }
  await app.dispose();

  const mem = OpenDAL.open("memory");
  await mem.writeText("hello.txt", "from-nsh-cli");
  expect(await mem.readText("hello.txt")).toBe("from-nsh-cli");
  mem.dispose();

  const s3 = OpenDAL.open("s3", {
    bucket: "example-bucket",
    region: "us-east-1",
    endpoint: "https://s3.us-east-1.amazonaws.com",
    access_key_id: "example-ak",
    secret_access_key: "example-sk",
  });
  const s3Signed = await s3.presignRead("hello.txt", 60);
  expect(s3Signed.url).toContain("example-bucket");
  s3.dispose();

  const r2 = OpenDAL.open("r2", {
    bucket: "example-bucket",
    account_id: "example-account",
    access_key_id: "example-r2-ak",
    secret_access_key: "example-r2-sk",
  });
  const r2Signed = await r2.presignRead("hello.txt", 60);
  expect(r2Signed.url).toContain("example-r2-ak");
  r2.dispose();

  const oss = OpenDAL.open("oss", {
    bucket: "example-bucket",
    endpoint: "https://oss-cn-hangzhou.aliyuncs.com",
    access_key_id: "example-oss-ak",
    access_key_secret: "example-oss-sk",
  });
  const ossSigned = await oss.presignRead("hello.txt", 60);
  expect(ossSigned.url).toContain("example-bucket");
  oss.dispose();
});
