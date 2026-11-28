"use client";

export default function ErrorPage({ error, reset }: { error: Error & { digest?: string }; reset: () => void }) {
  return (
    <main className="page">
      <section className="hero">
        <p className="eyebrow">Erro</p>
        <h1>Não foi possível ler o Data Warehouse</h1>
        <p className="hero-lede">
          Verifique se o PostgreSQL está no ar (<code>docker compose up -d</code>) e se o <code>.env.local</code> tem a
          senha do usuário <code>powerbi_ro</code>.
        </p>
        <p className="hero-lede muted">{error.message}</p>
        <button type="button" className="btn" onClick={reset}>
          Tentar de novo
        </button>
      </section>
    </main>
  );
}
