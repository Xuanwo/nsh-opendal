import process from "process";
import { expect, open, test } from "nsh/test";

test("nsh-opendal consumer E2E (memory, s3, r2, oss, http)", async () => {
  const app = await open("./App.tsx");
  await app.waitFor("text:/^(ok:|error:)/", { timeout: 15_000 });
  const texts = app.texts();
  const services = texts[0]?.split(",") ?? [];
  expect(services).toContain("memory");
  expect(services).toContain("s3");
  expect(services).toContain("r2");
  expect(services).toContain("oss");
  expect(services).toContain("http");
  const status = texts.find((t) => t.startsWith("ok:") || t.startsWith("error:"));
  if (process.env.NSH_EXPECT_WEB === "1") {
    expect(status).toBe("ok:web");
  } else {
    expect(status).toMatch(/^ok:(native|web)$/);
  }
  await app.dispose();
});
