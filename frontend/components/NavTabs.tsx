"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";

const TABS = [
  { href: "/", label: "Explorar espécies", match: (p: string) => p === "/" || p.startsWith("/taxon") },
  { href: "/projeto", label: "Projeto de dados", match: (p: string) => p.startsWith("/projeto") },
];

export default function NavTabs() {
  const path = usePathname() ?? "/";
  return (
    <nav className="tabs" aria-label="Seções">
      {TABS.map((t) => (
        <Link key={t.href} href={t.href} className={`tab${t.match(path) ? " active" : ""}`} aria-current={t.match(path) ? "page" : undefined}>
          {t.label}
        </Link>
      ))}
    </nav>
  );
}
