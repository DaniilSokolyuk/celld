// The test drives a real node process outside the execution domain.
#![allow(clippy::disallowed_methods)]

//! `crypto.DigestStream` hashes what it gets as it comes, and does not keep it.

use std::time::Duration;

mod support;
use support::Dev;

const CONFIG: &str = r#"{
  "name":"digests", "main":"index.js", "no_bundle":true,
  "compatibility_date":"2026-01-01"
}"#;

const WORKER: &str = r#"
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
    function* body() {
      for (let i = 0; i < 600; i++) yield new Uint8Array(1 << 20).fill(i);
    }
    return new Response(await digest("SHA-256", body()));
  },
};"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_digest_does_not_keep_the_body() {
    let dev = Dev::start(CONFIG, WORKER, &[]).await;
    let before = dev.memory();
    let mut most = before;
    let answer = dev.get("/large");
    tokio::pin!(answer);
    let (status, text) = loop {
        celld::asyncrt::select! {
            answer = &mut answer => break answer,
            () = tokio::time::sleep(Duration::from_millis(50)) => most = most.max(dev.memory()),
        }
    };
    assert_eq!(status, 200, "{text}");
    assert!(text.ends_with(" 629145600"), "{text}");
    // The dead chunks wait for the collector, so this is far below the body and not zero.
    assert!(most < before + 300, "{before} MiB grew to {most} MiB");

    assert_eq!(
        dev.get("/check").await,
        (200, r#"["mine","The DigestStream was disposed."]"#.into())
    );
}
