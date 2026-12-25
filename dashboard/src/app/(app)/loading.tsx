/** Shown until the server has the data. The bars have the size of the content, so that nothing jumps. */
export default function Loading() {
  return (
    <div className="loading" role="status">
      <span className="hidden">Loading</span>
      {Array.from({ length: 8 }, (_, i) => (
        <span key={i} className="bone" />
      ))}
    </div>
  );
}
