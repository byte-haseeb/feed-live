import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { addOne, newest, parseUpdates, retryDelay, watchPost } from "../lib/feed";

class FakeSocket {
  static all: FakeSocket[] = [];
  onmessage: ((e: { data: string }) => void) | null = null;
  onclose: (() => void) | null = null;
  constructor(public url: string) {
    FakeSocket.all.push(this);
  }
  close() {
    this.onclose?.();
  }
  send(likes: number, comments: number) {
    this.onmessage?.({
      data: JSON.stringify([
        { post: "p1", kind: "comments", total: comments },
        { post: "p1", kind: "likes", total: likes },
      ]),
    });
  }
}

const handlers = () => ({ onSnapshot: vi.fn(), onUpdate: vi.fn(), onStatus: vi.fn() });

beforeEach(() => {
  FakeSocket.all = [];
  vi.useFakeTimers();
  vi.stubGlobal("WebSocket", FakeSocket);
});

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

test("the first message is a snapshot and later ones are updates", () => {
  const h = handlers();
  watchPost("https://api.test", "p1", h);
  expect(FakeSocket.all[0].url).toBe("wss://api.test/posts/p1/live");

  FakeSocket.all[0].send(4, 1);
  FakeSocket.all[0].send(5, 1);
  expect(h.onSnapshot.mock.calls).toEqual([[{ likes: 4, comments: 1 }]]);
  expect(h.onUpdate.mock.calls).toEqual([[{ likes: 5, comments: 1 }]]);
  expect(h.onStatus.mock.calls).toEqual([["connecting"], ["live"]]);
});

test("a dropped connection reconnects and starts from a new snapshot", () => {
  const h = handlers();
  watchPost("http://api.test", "p1", h);
  FakeSocket.all[0].send(9, 0);
  FakeSocket.all[0].close();
  expect(h.onStatus).toHaveBeenLastCalledWith("reconnecting");

  vi.advanceTimersByTime(500);
  expect(FakeSocket.all).toHaveLength(2);
  FakeSocket.all[1].send(0, 0); // the server restarted with an empty store
  expect(h.onSnapshot).toHaveBeenLastCalledWith({ likes: 0, comments: 0 });
  expect(h.onStatus).toHaveBeenLastCalledWith("live");
});

test("stopping closes the socket and cancels a pending reconnect", () => {
  const h = handlers();
  const stop = watchPost("http://api.test", "p1", h);
  FakeSocket.all[0].close();
  stop();
  h.onStatus.mockClear();
  vi.advanceTimersByTime(60_000);
  expect(FakeSocket.all).toHaveLength(1);
  expect(h.onStatus).not.toHaveBeenCalled();
});

test("retry delay doubles, stops at 10s and has jitter", () => {
  const max = () => 1;
  expect([0, 1, 2, 10].map((n) => retryDelay(n, max))).toEqual([500, 1000, 2000, 10_000]);
  expect(retryDelay(0, () => 0)).toBe(250);
});

test("an older live total does not undo a like", () => {
  expect(newest({ likes: 6, comments: 2 }, { likes: 5 })).toEqual({ likes: 6, comments: 2 });
  expect(newest({ likes: 6, comments: 2 }, { likes: 7 })).toEqual({ likes: 7, comments: 2 });
});

test("messages that aren't a list of updates are ignored", () => {
  expect(parseUpdates("not json")).toBeNull();
  expect(parseUpdates('{"kind":"likes"}')).toBeNull();
  expect(parseUpdates('[null,{"kind":"shares","total":3},{"kind":"likes","total":2}]')).toEqual({ likes: 2 });
});

test("addOne throws when the API refuses", async () => {
  vi.stubGlobal("fetch", vi.fn(async () => new Response("shutting down", { status: 503 })));
  await expect(addOne("http://api.test", "p1", "likes")).rejects.toThrow("503");
});
