// Most checks are those of anolilab/celld (07b1038f, 64525ca7).
// TransformStream backpressure: the writable side waits for the readable's
// consumer. Each check runs inside the isolate and reports "ok" or why not.
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const chunk = new Uint8Array(128 * 1024);

function equal(actual, expected, what) {
  if (actual !== expected)
    throw new Error(`${what}: got ${JSON.stringify(actual)}, want ${JSON.stringify(expected)}`);
}

// Settles to "pending" unless the promise settled within a short window.
async function state(promise) {
  let result = "pending";
  promise.then(
    () => (result = "resolved"),
    (error) => (result = `rejected:${error?.message ?? error}`),
  );
  await sleep(50);
  return result;
}

const checks = {
  // Nothing reads the readable, so the write and ready both wait.
  async write_waits_for_a_reader() {
    const { readable, writable } = new TransformStream();
    const writer = writable.getWriter();
    equal(await state(writer.write(chunk)), "pending", "write with no reader");
    equal(writer.desiredSize <= 0, true, "desiredSize");
    equal(await state(writer.ready), "pending", "ready with no reader");
    void readable;
  },
  // A read pulls: the parked write runs, resolves, and the reader gets it.
  async a_read_releases_the_write() {
    const { readable, writable } = new TransformStream();
    const writer = writable.getWriter();
    const write = writer.write("a");
    equal(await state(write), "pending", "write before read");
    const reader = readable.getReader();
    const first = await reader.read();
    equal(first.value, "a", "chunk");
    equal(await state(write), "resolved", "write after read");
  },
  // A producer that never sees a reader stays bounded.
  async a_stalled_producer_stays_bounded() {
    const { writable } = new TransformStream();
    const writer = writable.getWriter();
    let completed = 0;
    void (async () => {
      for (let i = 0; i < 512; i++) {
        await writer.write(chunk);
        completed++;
      }
    })().catch(() => {});
    await sleep(200);
    equal(completed <= 2, true, `completed writes ${completed}`);
  },
  // A readable high-water mark of 2 lets two chunks run ahead of the reader.
  async read_ahead_follows_the_readable_high_water_mark() {
    const { writable } = new TransformStream({}, undefined, { highWaterMark: 2 });
    const writer = writable.getWriter();
    const writes = [writer.write(1), writer.write(2), writer.write(3)];
    equal(await state(writes[0]), "resolved", "first write");
    equal(await state(writes[1]), "resolved", "second write");
    equal(await state(writes[2]), "pending", "third write");
  },
  async a_readable_cancel_releases_a_parked_write() {
    const { readable, writable } = new TransformStream();
    const writer = writable.getWriter();
    const write = writer.write("a");
    void readable.cancel(new Error("gone"));
    equal(await state(write), "rejected:gone", "parked write after cancel");
  },
  async an_abort_releases_a_parked_write() {
    const { writable } = new TransformStream();
    const writer = writable.getWriter();
    const write = writer.write("a");
    void writer.abort(new Error("stop")).catch(() => {});
    equal(await state(write), "rejected:stop", "parked write after abort");
  },
  async a_controller_error_releases_a_parked_write() {
    let controller;
    const { writable } = new TransformStream({ start: (c) => (controller = c) });
    const writer = writable.getWriter();
    const write = writer.write("a");
    equal(await state(write), "pending", "write before error");
    controller.error(new Error("broken"));
    equal(await state(write), "rejected:broken", "parked write after controller.error");
  },
  async a_terminate_releases_a_parked_write() {
    let controller;
    const { writable } = new TransformStream({ start: (c) => (controller = c) });
    const writer = writable.getWriter();
    const write = writer.write("a");
    controller.terminate();
    equal((await state(write)).startsWith("rejected:"), true, "parked write after terminate");
  },
  // error() and terminate() from start() run before the writable exists.
  async an_error_from_start_rejects_the_first_write() {
    const { writable } = new TransformStream({ start: (c) => c.error(new Error("early")) });
    const writer = writable.getWriter();
    equal(await state(writer.write("a")), "rejected:early", "write after start error");
  },
  async a_terminate_from_start_rejects_the_first_write() {
    const { writable } = new TransformStream({ start: (c) => c.terminate() });
    const writer = writable.getWriter();
    equal((await state(writer.write("a"))).startsWith("rejected:"), true, "write after start terminate");
  },
  // `controller.error(null)` is an error like any other.
  async a_null_error_from_start_rejects_the_first_write() {
    const { writable } = new TransformStream({ start: (c) => c.error(null) });
    const writer = writable.getWriter();
    equal(await state(writer.write("a")), "rejected:null", "write after a null start error");
  },
  // The writable keeps the first error from start(), as the readable does.
  async the_first_error_from_start_is_the_one_kept() {
    const { writable } = new TransformStream({
      start(c) {
        c.error(new Error("first"));
        c.error(new Error("second"));
      },
    });
    const writer = writable.getWriter();
    equal(await state(writer.write("a")), "rejected:first", "write");
    equal(await state(writer.closed), "rejected:first", "closed");
  },
  // A transformer cancel that fails ends the writable with that failure, and
  // a parked write is released with it; one that succeeds ends it with the
  // cancel reason.
  async a_failing_transformer_cancel_errors_the_writable_with_its_failure() {
    const { readable, writable } = new TransformStream({
      cancel() {
        throw new Error("cancel failed");
      },
    });
    const writer = writable.getWriter();
    const write = writer.write("a");
    const cancelled = state(readable.cancel(new Error("reason")));
    equal(await cancelled, "rejected:cancel failed", "readable.cancel");
    equal(await state(write), "rejected:cancel failed", "parked write");
    equal(await state(writer.closed), "rejected:cancel failed", "closed");
  },
  async a_transformer_cancel_that_succeeds_errors_the_writable_with_the_reason() {
    const { readable, writable } = new TransformStream({ cancel() {} });
    const writer = writable.getWriter();
    const write = writer.write("a");
    equal(await state(readable.cancel(new Error("reason"))), "resolved", "readable.cancel");
    equal(await state(write), "rejected:reason", "parked write");
    equal(await state(writer.closed), "rejected:reason", "closed");
  },
  // The readable's pull follows the queued weight, not the chunk count: with
  // a sizing strategy and a high-water mark of 10, a write stays parked while
  // what is queued still weighs 10 or more.
  async a_weighted_readable_holds_writes_while_the_queue_is_heavy() {
    const { readable, writable } = new TransformStream(
      {},
      undefined,
      { highWaterMark: 10, size: (chunk) => chunk.length },
    );
    const writer = writable.getWriter();
    const writes = [
      writer.write("a"),
      writer.write("bbbbbbbbbbbb"),
      writer.write("c"),
    ];
    equal(await state(writes[0]), "resolved", "first write");
    equal(await state(writes[1]), "resolved", "second write");
    equal(await state(writes[2]), "pending", "third write while the queue weighs 13");
    const reader = readable.getReader();
    equal((await reader.read()).value, "a", "first chunk");
    // 12 are left: still over the mark, so nothing pulls.
    equal(await state(writes[2]), "pending", "third write while 12 remain");
    equal((await reader.read()).value, "bbbbbbbbbbbb", "second chunk");
    equal(await state(writes[2]), "resolved", "third write once the queue is light");
  },
  // `controller.error(null)` from flush is the stream's error like any other.
  async a_null_error_from_flush_is_the_close_error() {
    const { readable, writable } = new TransformStream({
      flush(controller) {
        controller.error(null);
      },
    });
    const writer = writable.getWriter();
    void readable.getReader().read().catch(() => {});
    equal(await state(writer.close()), "rejected:null", "close");
  },
  // A readable strategy whose size() throws errors the readable; the write
  // that enqueued it and the one parked behind it must not hang.
  async a_failing_size_releases_a_parked_write() {
    const { readable, writable } = new TransformStream(
      { transform: (c, controller) => controller.enqueue(c) },
      undefined,
      {
        highWaterMark: 1,
        size() {
          throw new Error("size failed");
        },
      },
    );
    const writer = writable.getWriter();
    const first = writer.write("a");
    const second = writer.write("b");
    const reader = readable.getReader();
    void reader.read().catch(() => {});
    equal((await state(first)).startsWith("rejected:"), true, "write whose size threw");
    equal((await state(second)).startsWith("rejected:"), true, "write behind it");
  },
  // The common shapes still flow: pipeThrough, a reader draining, a transform
  // that enqueues several chunks, and flush.
  async pipe_through_still_flows() {
    const source = new ReadableStream({
      start(controller) {
        for (const word of ["a", "b", "c"]) controller.enqueue(word);
        controller.close();
      },
    });
    const upper = new TransformStream({
      transform: (c, controller) => controller.enqueue(c.toUpperCase()),
      flush: (controller) => controller.enqueue("!"),
    });
    const out = [];
    for await (const part of source.pipeThrough(upper)) out.push(part);
    equal(out.join(""), "ABC!", "piped output");
  },
  async a_transform_may_enqueue_several_chunks() {
    const { readable, writable } = new TransformStream({
      transform(c, controller) {
        controller.enqueue(c);
        controller.enqueue(c + c);
      },
    });
    const writer = writable.getWriter();
    const written = writer.write("x").then(() => writer.close());
    const out = [];
    for await (const part of readable) out.push(part);
    await written;
    equal(out.join(","), "x,xx", "chunks");
  },
  // Text and compression streams sit on TransformStream; a producer that
  // writes before anyone reads must still get through them as before.
  async text_streams_still_flow() {
    const encoder = new TextEncoderStream();
    const writer = encoder.writable.getWriter();
    const written = writer.write("héllo").then(() => writer.close());
    const parts = [];
    for await (const part of encoder.readable) parts.push(part);
    await written;
    equal(parts.reduce((n, part) => n + part.length, 0), 6, "encoded bytes");
  },
  async compression_round_trip_still_flows() {
    const input = new TextEncoder().encode("round trip ".repeat(100));
    const compressed = new Blob([input]).stream().pipeThrough(new CompressionStream("gzip"));
    const text = await new Response(compressed.pipeThrough(new DecompressionStream("gzip"))).text();
    equal(text, "round trip ".repeat(100), "round trip");
  },
  // As in workerd: a compression stream takes all the input before a reader.
  async compression_does_not_wait_for_a_reader() {
    const gzip = new CompressionStream("gzip");
    const writer = gzip.writable.getWriter();
    const noise = new Uint8Array(64 * 1024);
    for (let i = 0; i < 8; i++) {
      crypto.getRandomValues(noise);
      await writer.write(noise);
    }
    await writer.close();
    const text = await new Response(
      gzip.readable.pipeThrough(new DecompressionStream("gzip"))).arrayBuffer();
    equal(text.byteLength, 512 * 1024, "round trip");
  },
  async a_text_stream_takes_one_chunk_ahead() {
    const writer = new TextEncoderStream().writable.getWriter();
    equal(await state(writer.write("a")), "resolved", "first write");
    equal(await state(writer.write("b")), "pending", "second write");
  },
  // One event that writes and reads in turn, with a queue of one.
  async one_event_writes_and_reads_in_turn() {
    const { readable, writable } = new TransformStream();
    const writer = writable.getWriter();
    const reader = readable.getReader();
    for (let i = 0; i < 100; i++) {
      const written = writer.write(i);
      equal((await reader.read()).value, i, "chunk");
      await written;
      await writer.ready;
    }
    const closed = writer.close();
    equal((await reader.read()).done, true, "end");
    await closed;
  },
  // A close waits for the writes before it, and not for a reader of its own.
  async a_close_goes_after_the_parked_writes() {
    const { readable, writable } = new TransformStream();
    const writer = writable.getWriter();
    void writer.write("a");
    const closed = writer.close();
    equal(await state(closed), "pending", "close behind a parked write");
    const out = [];
    for await (const part of readable) out.push(part);
    equal(out.join(), "a", "chunks");
    equal(await state(closed), "resolved", "close");
    const empty = new TransformStream();
    equal(await state(empty.writable.close()), "resolved", "close of an empty stream");
  },
  // A transform that throws, with a reader on the other side.
  async a_throwing_transform_errors_both_sides() {
    const { readable, writable } = new TransformStream({
      transform() { throw new Error("no"); },
    });
    const writer = writable.getWriter();
    const read = readable.getReader().read();
    equal(await state(writer.write("a")), "rejected:no", "write");
    equal(await state(read), "rejected:no", "read");
    equal(await state(writer.write("b")), "rejected:no", "next write");
  },
  // A source that fails, and a reader that goes, through a pipe.
  async a_pipe_carries_errors_and_cancels() {
    const failing = new ReadableStream({
      pull(controller) { controller.error(new Error("source")); },
    }).pipeThrough(new TransformStream());
    equal(await state(failing.getReader().read()), "rejected:source", "read");
    let reason;
    const reader = new ReadableStream({
      pull(controller) { controller.enqueue(chunk); },
      cancel(value) { reason = value.message; },
    }).pipeThrough(new TransformStream()).getReader();
    await reader.read();
    await reader.cancel(new Error("enough"));
    await sleep(50);
    equal(reason, "enough", "the source hears of it");
  },
  // The parked write of a transform that gives many chunks for one.
  async many_chunks_for_one_hold_the_next_write() {
    const { readable, writable } = new TransformStream({
      transform(value, controller) {
        for (let i = 0; i < 5; i++) controller.enqueue(value + i);
      },
    });
    const writer = writable.getWriter();
    const reader = readable.getReader();
    const [first, second] = [writer.write("a"), writer.write("b")];
    for (let i = 0; i < 5; i++) {
      equal(await state(second), "pending", `second write after ${i} reads`);
      equal((await reader.read()).value, "a" + i, "chunk");
    }
    equal(await state(first), "resolved", "first write");
    equal((await reader.read()).value, "b0", "chunk of the second");
    equal(await state(second), "resolved", "second write");
  },
};


let completed = 0;
let ended = "no";
const produce = async (writable, count, bytes) => {
  completed = 0;
  ended = "no";
  const writer = writable.getWriter();
  try {
    for (; completed < count; completed++) await writer.write(new Uint8Array(bytes).fill(1));
    await writer.close();
    ended = "closed";
  } catch (error) {
    ended = "failed";
  }
};

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/progress") return new Response(`${completed} ${ended}`);
    if (url.pathname === "/stream") {
      const { readable, writable } = new TransformStream();
      ctx.waitUntil(produce(writable, Number(url.searchParams.get("count")), 1 << 20));
      return new Response(readable);
    }
    const results = [];
    await Promise.all(Object.entries(checks).map(async ([name, check]) => {
      try {
        const late = sleep(5000).then(() => { throw new Error("hangs"); });
        await Promise.race([check(), late]);
      } catch (error) {
        results.push(`${name}: ${error?.message ?? error}`);
      }
    }));
    return Response.json({ checks: Object.keys(checks).length, wrong: results });
  },
};
