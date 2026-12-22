"use client";

import { useEffect, useState } from "react";
import { addOne, newest, watchPost, type Counts, type Kind, type Status } from "../lib/feed";

const API = process.env.NEXT_PUBLIC_FEED_API ?? "http://localhost:8080";

const STATUS_TEXT: Record<Status, string> = {
  connecting: "Connecting…",
  live: "Live",
  reconnecting: "Connection lost, retrying…",
};

export default function PostCard({ id, title, body }: { id: string; title: string; body: string }) {
  const [counts, setCounts] = useState<Counts | null>(null);
  const [status, setStatus] = useState<Status>("connecting");
  const [failed, setFailed] = useState(false);

  useEffect(
    () =>
      watchPost(API, id, {
        onSnapshot: setCounts,
        onUpdate: (next) => setCounts((prev) => newest(prev, next)),
        onStatus: setStatus,
      }),
    [id],
  );

  async function add(kind: Kind) {
    try {
      const reply = await addOne(API, id, kind);
      setCounts((prev) => newest(prev, reply));
      setFailed(false);
    } catch {
      setFailed(true);
    }
  }

  return (
    <article className="card">
      <h2>{title}</h2>
      <p>{body}</p>
      <div className="row">
        <button type="button" onClick={() => add("likes")}>
          Like <span className="count">{counts?.likes ?? "–"}</span>
        </button>
        <button type="button" onClick={() => add("comments")}>
          Comment <span className="count">{counts?.comments ?? "–"}</span>
        </button>
        <span className={`status ${status}`} role="status">
          {STATUS_TEXT[status]}
        </span>
      </div>
      {failed && (
        <p className="error" role="alert">
          That didn&apos;t go through. Please try again.
        </p>
      )}
    </article>
  );
}
