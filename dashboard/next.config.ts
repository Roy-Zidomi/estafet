import { join } from "node:path";

import type { NextConfig } from "next";

const root = join(import.meta.dirname, "..");

const config: NextConfig = {
  output: "standalone",
  // The SDK is a package of this repository, so the build has to look one folder up.
  outputFileTracingRoot: root,
  turbopack: { root },
  serverExternalPackages: ["@grpc/grpc-js"],
  poweredByHeader: false,
  headers: async () => [
    {
      source: "/:path*",
      headers: [
        {
          key: "Content-Security-Policy",
          value: "frame-ancestors 'none'; base-uri 'none'; form-action 'self'; object-src 'none'",
        },
        { key: "X-Frame-Options", value: "DENY" },
        { key: "X-Content-Type-Options", value: "nosniff" },
        { key: "Referrer-Policy", value: "same-origin" },
      ],
    },
  ],
};

export default config;
