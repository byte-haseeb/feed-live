// Client for the feed-live API: one POST helper and a WebSocket that reconnects.

export type Kind = "likes" | "comments";
export type Counts = Record<Kind, number>;
export type Update = { post: string; kind: Kind; total: number };
export type Status = "connecting" | "live" | "reconnecting";

export async function addOne(api: string, post: string, kind: Kind): Promise<Counts> {
  // No headers or body, so the browser sends it without a CORS preflight.
  const res = await fetch(`${api}/posts/${post}/${kind}`, { method: "POST" });
  if (!res.ok) throw new Error(`POST ${kind} failed with ${res.status}`);
  const { likes, comments } = (await res.json()) as Counts;
  return { likes, comments };
}

// The API can only add, so of two numbers for the same counter the higher one
// is newer. A POST reply already includes likes that aren't saved yet, and a
// live total sent just before it must not pull the number back down.
export function newest(prev: Counts | null, next: Partial<Counts>): Counts {
  return {
    likes: Math.max(prev?.likes ?? 0, next.likes ?? 0),
    comments: Math.max(prev?.comments ?? 0, next.comments ?? 0),
  };
}

export function parseUpdates(data: unknown): Partial<Counts> | null {
  let list: unknown;
  try {
    list = JSON.parse(String(data));
  } catch {
    return null;
  }
  if (!Array.isArray(list)) return null;
  const out: Partial<Counts> = {};
  for (const u of list as Partial<Update>[]) {
    if ((u?.kind === "likes" || u?.kind === "comments") && typeof u.total === "number") {
      out[u.kind] = u.total;
    }
  }
  return out;
}

const FIRST_DELAY_MS = 500;
const MAX_DELAY_MS = 10_000;

// Doubles from 500ms to 10s. The random half keeps every open page from
// reconnecting at the same moment after a server restart.
export function retryDelay(attempt: number, random: () => number = Math.random): number {
  const full = Math.min(FIRST_DELAY_MS * 2 ** attempt, MAX_DELAY_MS);
  return full / 2 + (full / 2) * random();
}

export type WatchHandlers = {
  // First message on each connection: the saved totals. Replace what you have,
  // because the server may have restarted with lower numbers.
  onSnapshot: (counts: Counts) => void;
  onUpdate: (counts: Partial<Counts>) => void;
  onStatus: (status: Status) => void;
};

// Watches one post until the returned function is called.
export function watchPost(api: string, post: string, handlers: WatchHandlers): () => void {
  const url = `${api.replace(/^http/, "ws")}/posts/${post}/live`;
  let socket: WebSocket | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let attempt = 0;
  let stopped = false;

  const connect = () => {
    const ws = new WebSocket(url);
    socket = ws;
    let gotSnapshot = false;

    ws.onmessage = (event) => {
      if (stopped) return;
      const counts = parseUpdates(event.data);
      if (!counts) return;
      if (gotSnapshot) {
        handlers.onUpdate(counts);
        return;
      }
      gotSnapshot = true;
      attempt = 0;
      handlers.onSnapshot(newest(null, counts));
      handlers.onStatus("live");
    };
    // A failed connection fires close as well, so this covers both.
    ws.onclose = () => {
      if (stopped) return;
      handlers.onStatus("reconnecting");
      timer = setTimeout(connect, retryDelay(attempt++));
    };
  };

  handlers.onStatus("connecting");
  connect();

  return () => {
    stopped = true;
    clearTimeout(timer);
    socket?.close();
  };
}
