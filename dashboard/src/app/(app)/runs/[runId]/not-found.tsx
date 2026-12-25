import Link from "next/link";

export default function NotFound() {
  return (
    <div className="empty">
      <h1>There is no such run</h1>
      <p>
        <Link href="/">Show all runs</Link>
      </p>
    </div>
  );
}
