// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! `crypto.DigestStream`, and `Hash` and `Hmac` of `node:crypto`, hash what they get as it
//! comes, and do not keep it.

use std::time::Duration;

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"digests", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01", "compatibility_flags":["nodejs_compat"]
}"#;

const WORKER: &str = r#"
import { createHash, createHmac, createSecretKey } from "node:crypto";
const hex = (buffer) =>
  Array.from(new Uint8Array(buffer), (byte) => byte.toString(16).padStart(2, "0")).join("");
const digest = async (name, chunks) => {
  const stream = new crypto.DigestStream(name);
  const writer = stream.getWriter();
  for (const chunk of chunks) await writer.write(chunk);
  await writer.close();
  return `${hex(await stream.digest)} ${stream.bytesWritten}`;
};
export default {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/check") {
      const wrong = [];
      // The words of each algorithm, and "123456789", the usual check of a CRC.
      const chunks = ["1234", new Uint8Array(0), new TextEncoder().encode("567"),
        new Uint8Array([0, 56, 57]).subarray(1).slice().buffer];
      const whole = new TextEncoder().encode("123456789");
      for (const name of ["MD5", "SHA-1", "SHA-256", "SHA-384", "SHA-512"]) {
        const expected = `${hex(await crypto.subtle.digest(name, whole))} 9`;
        if (await digest(name, chunks) !== expected) wrong.push(name);
      }
      for (const [name, expected] of [["CRC32", "cbf43926"], ["CRC32C", "e3069283"],
        ["CRC64NVME", "ae8b14860a799888"]])
        if (await digest(name, chunks) !== `${expected} 9`) wrong.push(name);

      // Two at a time do not mix, and a buffer that is used again was hashed before.
      const [one, other] = [new crypto.DigestStream("MD5"), new crypto.DigestStream("MD5")];
      const [a, b] = [one.getWriter(), other.getWriter()];
      const buffer = new TextEncoder().encode("a");
      await a.write(buffer);
      buffer[0] = 98;
      await b.write(buffer);
      await Promise.all([a.close(), b.close()]);
      if (hex(await one.digest) !== "0cc175b9c0f1b6a831c399e269772661") wrong.push("a");
      if (hex(await other.digest) !== "92eb5ffee6ae2fec3ad71c777531578f") wrong.push("b");

      const aborted = new crypto.DigestStream("MD5");
      await aborted.abort(new Error("mine"));
      wrong.push(await aborted.digest.catch((error) => error.message));
      const disposed = new crypto.DigestStream("MD5");
      disposed[Symbol.dispose]();
      wrong.push(await disposed.digest.catch((error) => error.message));
      return Response.json(wrong);
    }
    if (pathname === "/node") {
      // Around the size where the host takes the hash over, whole and in parts, against
      // Web Crypto. The keys are shorter than a block, as long, and longer.
      const wrong = [];
      const names = { md5: "MD5", sha1: "SHA-1", sha256: "SHA-256", sha384: "SHA-384", sha512: "SHA-512" };
      for (const size of [0, 5, 65535, 65536, 65537, 200000]) {
        const data = new Uint8Array(size).map((_, i) => i * 7);
        const parts = (sink) => {
          for (let at = 0; at < size; at += 30011) sink.update(data.subarray(at, at + 30011));
          return sink;
        };
        for (const [name, web] of Object.entries(names)) {
          const expected = hex(await crypto.subtle.digest(web, data));
          if (createHash(name).update(data).digest("hex") !== expected) wrong.push([name, size]);
          const hash = parts(createHash(name));
          const copy = hash.copy();
          const longer = hash.copy().update("more");
          if (hash.digest("hex") !== expected) wrong.push([name, size, "parts"]);
          if (copy.digest("hex") !== expected) wrong.push([name, size, "copy"]);
          const more = new Uint8Array([...data, ...new TextEncoder().encode("more")]);
          if (longer.digest("hex") !== hex(await crypto.subtle.digest(web, more)))
            wrong.push([name, size, "longer copy"]);
          if (web === "MD5") continue;
          for (const length of [3, 64, 128, 200]) {
            const bytes = new Uint8Array(length).fill(length);
            const key = await crypto.subtle.importKey(
              "raw", bytes, { name: "HMAC", hash: web }, false, ["sign"]);
            const mac = hex(await crypto.subtle.sign("HMAC", key, data));
            const secret = length === 3 ? createSecretKey(bytes) : bytes;
            if (parts(createHmac(name, secret)).digest("hex") !== mac)
              wrong.push([name, size, "hmac", length]);
          }
        }
      }
      return Response.json(wrong);
    }
    function* body() {
      for (let i = 0; i < 600; i++) yield new Uint8Array(1 << 20).fill(i);
    }
    if (pathname === "/large") return new Response(await digest("SHA-256", body()));
    const sink = pathname === "/hash" ? createHash("sha256") : createHmac("sha256", "key");
    // The isolate collects between the turns only.
    let n = 0;
    for (const chunk of body()) {
      sink.update(chunk);
      if (n++ % 8 === 0) await new Promise((done) => setTimeout(done, 1));
    }
    return new Response(`${sink.digest("hex")} 629145600`);
  },
};"#;

/// Ask for the hash of 600 MB, and hold the memory of the node against it.
async fn large(dev: &Dev, path: &str) -> String {
    let before = dev.memory();
    let mut most = before;
    let answer = dev.get(path);
    tokio::pin!(answer);
    let (status, text) = loop {
        celld::asyncrt::select! {
            answer = &mut answer => break answer,
            () = tokio::time::sleep(Duration::from_millis(50)) => most = most.max(dev.memory()),
        }
    };
    assert_eq!(status, 200, "{path}: {text}");
    assert!(text.ends_with(" 629145600"), "{path}: {text}");
    // The dead chunks wait for the collector, so this is far below the body and not zero.
    assert!(
        most < before + 300,
        "{path}: {before} MiB grew to {most} MiB"
    );
    text
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_digest_does_not_keep_the_body() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let streamed = large(&dev, "/large").await;
    assert_eq!(
        dev.get("/check").await,
        (200, r#"["mine","The DigestStream was disposed."]"#.into())
    );

    assert_eq!(large(&dev, "/hash").await, streamed);
    large(&dev, "/hmac").await;
    assert_eq!(dev.get("/node").await, (200, "[]".into()));
}
