import PostCard from "./PostCard";

const POSTS = [
  { id: "p1", title: "Monday release notes", body: "Search is faster and exports now include dates." },
  { id: "p2", title: "Office plants, ranked", body: "The cactus is still winning. Nobody has watered it." },
  { id: "p3", title: "Question for the team", body: "Which meeting would you drop first?" },
];

export default function Page() {
  return (
    <main>
      <h1>feed-live</h1>
      <p className="intro">
        Open this page in two windows and like a post in one of them. The other window follows. Comment only adds to
        the counter; no text is stored.
      </p>
      {POSTS.map((post) => (
        <PostCard key={post.id} {...post} />
      ))}
    </main>
  );
}
