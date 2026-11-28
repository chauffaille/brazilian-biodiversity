import Link from "next/link";

export default function NotFound() {
  return (
    <main className="page">
      <section className="hero">
        <p className="eyebrow">404</p>
        <h1>Grupo não encontrado</h1>
        <p className="hero-lede">Este táxon não tem registros na camada gold.</p>
        <Link className="back" href="/">
          ← Voltar ao início
        </Link>
      </section>
    </main>
  );
}
