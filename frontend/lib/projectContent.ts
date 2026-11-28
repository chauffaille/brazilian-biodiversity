// Static portfolio content (UI text in Portuguese). Kept short on purpose.

export type LayerCard = {
  key: "source" | "bronze" | "silver" | "dq" | "gold" | "serve";
  name: string;
  role: string;
  text: string;
  stack: string[];
};

export const LAYERS: LayerCard[] = [
  {
    key: "source",
    name: "Fonte",
    role: "Observações do Brasil",
    text: "API pública do iNaturalist, filtrada para o Brasil. Respeita os limites de uso: no máximo 50 chamadas por minuto e menos de 10 mil por dia.",
    stack: ["iNaturalist API", "REST · JSON"],
  },
  {
    key: "bronze",
    name: "Bronze",
    role: "JSON bruto, imutável",
    text: "Cada página da API é salva como chegou, em .json.gz, e nunca é sobrescrita. Cargas incrementais por data de atualização, com checkpoint para retomar de onde parou.",
    stack: ["Python", "requests", "boto3", "MinIO (S3)"],
  },
  {
    key: "silver",
    name: "Silver",
    role: "Tabelas tipadas, UPSERT idempotente",
    text: "O Spark lê os arquivos novos, aplica schemas explícitos e grava em tabelas relacionais. Cada lote entra numa única transação; reprocessar não duplica nada.",
    stack: ["PySpark", "PostgreSQL", "psycopg2"],
  },
  {
    key: "dq",
    name: "Qualidade",
    role: "Portão antes da Gold",
    text: "Checks automáticos sobre a Silver: coordenadas, datas, volumes e duplicidades. Um erro crítico bloqueia a Gold; os registros suspeitos ficam anotados, nunca são apagados.",
    stack: ["Great Expectations"],
  },
  {
    key: "gold",
    name: "Gold",
    role: "Modelo dimensional",
    text: "O dbt monta fatos, dimensões, histórico (SCD2) e agregados, com mais de 100 testes. Só fotos com licença aberta chegam a esta camada.",
    stack: ["dbt Core", "dbt_utils", "PostgreSQL"],
  },
  {
    key: "serve",
    name: "Consumo",
    role: "Frontend Next.js · Brazilian Biodiversity",
    text: "Este site lê a Gold ao vivo, com um usuário somente leitura: mosaico de fotos do reino à espécie e esta página do projeto.",
    stack: ["Next.js"],
  },
];

export const PLATFORM = ["Apache Airflow 3", "Docker Compose", "pytest"];

export type DagMeta = { layer: string; title: string; trigger: string };

export const DAGS: Record<string, DagMeta> = {
  dag_ingest_observations: { layer: "Bronze", title: "Ingestão de observações", trigger: "De hora em hora" },
  dag_ingest_reference_data: { layer: "Bronze", title: "Dados de referência", trigger: "Diária" },
  dag_bronze_to_silver: { layer: "Silver", title: "Bronze → Silver", trigger: "De hora em hora" },
  dag_data_quality: { layer: "Qualidade", title: "Qualidade de dados", trigger: "Por asset" },
  dag_silver_to_gold: { layer: "Gold", title: "Silver → Gold", trigger: "Por asset" },
  dag_deletion_sweep: { layer: "Manutenção", title: "Varredura de exclusões", trigger: "Semanal" },
};

export const DECISIONS = [
  { title: "Bronze imutável", text: "Cada resposta da API é gravada uma única vez." },
  { title: "Idempotência", text: "Reprocessar tudo gera zero alterações." },
  { title: "Uma transação por lote", text: "Ou o lote entra inteiro, ou não entra." },
  { title: "Qualidade como portão", text: "Se um check crítico falha, a Gold não roda." },
  { title: "Recuperação de falhas", text: "Retoma do checkpoint, sem chamar a API de novo." },
  { title: "Licenças respeitadas", text: "Só fotos Creative Commons chegam à Gold." },
];
