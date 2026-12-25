import type { Metadata, Viewport } from "next";

import "./globals.css";

export const metadata: Metadata = { title: { default: "Estafet", template: "%s · Estafet" } };
export const viewport: Viewport = { colorScheme: "light dark" };

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
