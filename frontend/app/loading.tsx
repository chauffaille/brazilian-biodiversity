export default function Loading() {
  return (
    <main className="page">
      <section className="hero">
        <p className="eyebrow">Carregando…</p>
        <div className="skeleton-title" />
      </section>
      <ul className="mosaic">
        {Array.from({ length: 12 }, (_, i) => (
          <li key={i} className={`tile skeleton ${i === 0 ? "tile-lg" : i === 3 ? "tile-wide" : "tile-sm"}`} />
        ))}
      </ul>
    </main>
  );
}
