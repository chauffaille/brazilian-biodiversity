"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import {
  displayName,
  establishmentLabel,
  fmt,
  formatDate,
  iucnInfo,
  RANK_LABEL,
  type LineageItem,
  type SpeciesPhoto,
  type SpeciesPhotosPage,
  type TaxonNode,
} from "@/lib/types";

const PAGE = 48;

export default function SpeciesModal({
  species,
  lineage,
  onClose,
}: {
  species: TaxonNode;
  lineage: LineageItem[];
  onClose: () => void;
}) {
  const [photos, setPhotos] = useState<SpeciesPhoto[]>([]);
  const [total, setTotal] = useState<number | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [index, setIndex] = useState(0);
  const panelRef = useRef<HTMLDivElement>(null);
  const thumbsRef = useRef<HTMLDivElement>(null);

  const loadMore = useCallback(
    async (offset: number) => {
      setLoading(true);
      setError(null);
      try {
        const res = await fetch(`/api/species/${species.taxon_id}/photos?limit=${PAGE}&offset=${offset}`);
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        const data = (await res.json()) as SpeciesPhotosPage;
        setTotal(data.total);
        setPhotos((prev) => (offset === 0 ? data.photos : [...prev, ...data.photos]));
      } catch (e) {
        setError(e instanceof Error ? e.message : "Erro ao carregar as fotos");
      } finally {
        setLoading(false);
      }
    },
    [species.taxon_id],
  );

  useEffect(() => {
    setPhotos([]);
    setTotal(null);
    setIndex(0);
    void loadMore(0);
  }, [loadMore]);

  // Lock page scroll, focus the dialog, keyboard: Esc closes, arrows navigate.
  useEffect(() => {
    const prevOverflow = document.body.style.overflow;
    document.body.style.overflow = "hidden";
    panelRef.current?.focus();
    return () => {
      document.body.style.overflow = prevOverflow;
    };
  }, []);

  const canNext = index < photos.length - 1 || (total !== null && photos.length < total);
  const go = useCallback(
    (delta: number) => {
      setIndex((i) => {
        const next = i + delta;
        if (next < 0) return i;
        if (next >= photos.length) {
          if (total !== null && photos.length < total && !loading) void loadMore(photos.length);
          return i;
        }
        return next;
      });
    },
    [photos.length, total, loading, loadMore],
  );

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") onClose();
      else if (e.key === "ArrowRight") go(1);
      else if (e.key === "ArrowLeft") go(-1);
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [go, onClose]);

  // Keep the active thumbnail in view.
  useEffect(() => {
    thumbsRef.current?.querySelector<HTMLElement>(`[data-i="${index}"]`)?.scrollIntoView({ block: "nearest", inline: "nearest" });
  }, [index]);

  const current = photos[index];
  const name = displayName(species);
  const iucn = iucnInfo(species.iucn_status);
  const establishment = establishmentLabel(species.establishment_means_brazil);
  const path = lineage.filter((l) => l.rank !== "species");

  return (
    <div className="modal-backdrop" onMouseDown={(e) => e.target === e.currentTarget && onClose()}>
      <div className="modal" role="dialog" aria-modal="true" aria-label={`Fotos de ${name}`} tabIndex={-1} ref={panelRef}>
        <div className="flagstripe" aria-hidden>
          <span />
          <span />
          <span />
        </div>
        <header className="modal-head">
          <div>
            <p className="eyebrow">{RANK_LABEL.species.one}</p>
            <h2 className="modal-title">{name}</h2>
            {name !== species.scientific_name && <p className="modal-sci">{species.scientific_name}</p>}
          </div>
          <button type="button" className="icon-btn" onClick={onClose} aria-label="Fechar">
            ✕
          </button>
        </header>

        <div className="modal-body">
          <section className="viewer">
            {current ? (
              <>
                {/* eslint-disable-next-line @next/next/no-img-element */}
                <img key={current.photo_id} src={current.url_large} alt={`${name} – foto ${index + 1}`} className="viewer-img" />
                <button type="button" className="nav nav-prev" onClick={() => go(-1)} disabled={index === 0} aria-label="Foto anterior">
                  ‹
                </button>
                <button type="button" className="nav nav-next" onClick={() => go(1)} disabled={!canNext} aria-label="Próxima foto">
                  ›
                </button>
                <span className="viewer-count">
                  {index + 1} / {fmt.format(total ?? photos.length)}
                </span>
              </>
            ) : (
              <div className="viewer-empty">
                {error ? `Não foi possível carregar as fotos (${error}).` : loading ? "Carregando fotos…" : "Esta espécie não tem fotos com licença aberta."}
              </div>
            )}
          </section>

          <aside className="info">
            <dl className="facts">
              <div>
                <dt>Registros</dt>
                <dd>{fmt.format(species.observations)}</dd>
              </div>
              <div>
                <dt>Fotos abertas</dt>
                <dd>{fmt.format(total ?? species.photos)}</dd>
              </div>
              {iucn && (
                <div>
                  <dt>IUCN</dt>
                  <dd>
                    <span className={`chip iucn iucn-${iucn.code}`}>{iucn.code}</span> {iucn.label}
                  </dd>
                </div>
              )}
              {establishment && (
                <div>
                  <dt>No Brasil</dt>
                  <dd>{establishment}</dd>
                </div>
              )}
            </dl>

            {path.length > 0 && (
              <ol className="lineage">
                {path.map((l) => (
                  <li key={l.node_key}>
                    <span>{RANK_LABEL[l.rank].one}</span> {l.scientific_name}
                  </li>
                ))}
              </ol>
            )}

            {current && (
              <div className="photo-meta">
                <p className="credit">{current.attribution}</p>
                <p>
                  Licença <strong>{current.license_code.toUpperCase()}</strong>
                  {current.is_research_grade && <span className="chip rg">Grau de pesquisa</span>}
                </p>
                {current.observed_on && <p>Observada em {formatDate(current.observed_on)}</p>}
                {(current.municipality_name || current.state_name) && (
                  <p>{[current.municipality_name, current.state_code ?? current.state_name].filter(Boolean).join(" – ")}</p>
                )}
                {current.observer_login && <p>Por @{current.observer_login}</p>}
                <a
                  href={current.uri ?? `https://www.inaturalist.org/observations/${current.observation_id}`}
                  target="_blank"
                  rel="noreferrer"
                  className="ext"
                >
                  Ver observação no iNaturalist ↗
                </a>
              </div>
            )}
          </aside>
        </div>

        <div className="thumbs" ref={thumbsRef}>
          {photos.map((p, i) => (
            <button
              type="button"
              key={`${p.observation_id}-${p.photo_id}`}
              data-i={i}
              className={`thumb${i === index ? " active" : ""}`}
              onClick={() => setIndex(i)}
              aria-label={`Foto ${i + 1}`}
            >
              {/* eslint-disable-next-line @next/next/no-img-element */}
              <img src={p.url_medium} alt="" loading="lazy" />
            </button>
          ))}
          {total !== null && photos.length < total && (
            <button type="button" className="thumb more" onClick={() => loadMore(photos.length)} disabled={loading}>
              {loading ? "…" : `+${fmt.format(total - photos.length)}`}
            </button>
          )}
        </div>
      </div>
    </div>
  );
}
