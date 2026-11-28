import path from "node:path";
import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  reactStrictMode: true,
  // pg is a Node-only driver: keep it out of the bundler.
  serverExternalPackages: ["pg"],
  // This folder is the app root (there is also an empty package-lock.json in the repo root).
  turbopack: { root: path.resolve(__dirname) },
};

export default nextConfig;
