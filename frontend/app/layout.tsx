import type { Metadata } from "next";
import Link from "next/link";
import NavTabs from "@/components/NavTabs";
import "./globals.css";

export const metadata: Metadata = {
  title: "Brazilian Biodiversity",
  description: "Mosaico de fotos dos registros do iNaturalist no Brasil, do reino à espécie, e o projeto de engenharia de dados por trás dele.",
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="pt-BR">
      <body>
        <header className="topbar">
          <div className="flagstripe" aria-hidden>
            <span />
            <span />
            <span />
          </div>
          <div className="topbar-inner">
            <Link href="/" className="brand">
              <span className="brand-mark" aria-hidden>
                <span />
              </span>
              <span className="brand-text">
                Brazilian <b>Biodiversity</b>
              </span>
            </Link>
            <NavTabs />
          </div>
        </header>
        {children}
        <footer className="footer">
          <div className="flagstripe thin" aria-hidden>
            <span />
            <span />
            <span />
          </div>
          <p>
            Dados: iNaturalist (inaturalist.org) · fotos com licenças Creative Commons, com crédito aos autores · pipeline
            Bronze → Silver → Gold em Python, Spark, dbt e Airflow.
          </p>
        </footer>
      </body>
    </html>
  );
}
