// Runs the client against the real Go server. Skipped unless FEED_API_URL is set.
import { expect, test, vi } from "vitest";
import { addOne, newest, watchPost, type Counts } from "../lib/feed";

const api = process.env.FEED_API_URL;

test.skipIf(!api)("a like shows up for someone else watching the post", async () => {
  const post = `web-${Date.now()}`;
  let seen: Counts | null = null;
  const stop = watchPost(api!, post, {
    onSnapshot: (c) => (seen = c),
    onUpdate: (c) => (seen = newest(seen, c)),
    onStatus: () => {},
  });
  try {
    await vi.waitFor(() => expect(seen).toEqual({ likes: 0, comments: 0 }), 3000);
    await addOne(api!, post, "likes");
    expect(await addOne(api!, post, "likes")).toEqual({ likes: 2, comments: 0 });
    await vi.waitFor(() => expect(seen).toEqual({ likes: 2, comments: 0 }), 3000);
  } finally {
    stop();
  }
});
